use crate::{
    binlog_error::BinlogError,
    constants,
    event::{
        delete_rows_event::DeleteRowsEvent, event_data::*, event_header::EventHeader,
        gtid_event::GtidEvent, previous_gtids_event::PreviousGtidsEvent, query_event::QueryEvent,
        rotate_event::RotateEvent, rows_query_event::RowsQueryEvent,
        table_map::table_metadata::signedness_includes_year, table_map_event::TableMapEvent,
        transaction_payload_event::TransactionPayloadEvent, update_rows_event::UpdateRowsEvent,
        write_rows_event::WriteRowsEvent, xa_prepare_event::XaPrepareEvent, xid_event::XidEvent,
    },
    event::{event_type::EventType, format_description_event::FormatDescriptionEvent},
};

use std::{
    collections::HashMap,
    io::{Cursor, Read, Seek, SeekFrom},
};

#[derive(Default)]
pub struct BinlogParser {
    pub checksum_length: u8,
    pub table_map_event_by_table_id: HashMap<u64, TableMapEvent>,
    pub server_version: Option<String>,
}

const MAGIC_VALUE: [u8; 4] = [0xfeu8, 0x62, 0x69, 0x6e];

impl BinlogParser {
    pub fn new(checksum_length: u8) -> Self {
        Self {
            checksum_length,
            table_map_event_by_table_id: HashMap::new(),
            server_version: None,
        }
    }

    pub fn check_magic<S: Read + Seek>(&mut self, stream: &mut S) -> Result<(), BinlogError> {
        let mut magic = [0u8; 4];
        stream.read_exact(&mut magic)?;
        match magic {
            MAGIC_VALUE => Ok(()),
            _ => Err(BinlogError::UnexpectedData("bad magic".into())),
        }
    }

    pub fn next<S: Read + Seek>(
        &mut self,
        stream: &mut S,
    ) -> Result<(EventHeader, EventData), BinlogError> {
        let header = EventHeader::parse(stream)?;
        let data_length = header.event_length as usize
            - constants::EVENT_HEADER_LENGTH
            - self.checksum_length as usize;

        let buf = self.read_event_data(stream, data_length)?;
        self.parse_body(header, &buf)
    }

    /// Parse a buffered event without copying its body.
    pub(crate) fn next_slice(
        &mut self,
        event: &[u8],
    ) -> Result<(EventHeader, EventData), BinlogError> {
        let header = EventHeader::parse(&mut Cursor::new(event))?;
        let event_length = header.event_length as usize;
        let header_length = constants::EVENT_HEADER_LENGTH;
        let checksum_length = self.checksum_length as usize;

        if event_length < header_length + checksum_length || event_length > event.len() {
            return Err(BinlogError::UnexpectedData(
                "invalid binlog event length".into(),
            ));
        }

        let body = &event[header_length..event_length - checksum_length];
        self.parse_body(header, body)
    }

    fn parse_body(
        &mut self,
        header: EventHeader,
        body: &[u8],
    ) -> Result<(EventHeader, EventData), BinlogError> {
        let data_length = body.len();
        let mut cursor = Cursor::new(body);

        let event_type = EventType::from_code(header.event_type);
        match event_type {
            EventType::FormatDescription => {
                let event_data = FormatDescriptionEvent::parse(&mut cursor, data_length)?;
                self.checksum_length = event_data.checksum_type.get_length();
                self.server_version = Some(event_data.server_version.clone());
                Ok((header, EventData::FormatDescription(event_data)))
            }

            EventType::PreviousGtids => Ok((
                header,
                EventData::PreviousGtids(PreviousGtidsEvent::parse(&mut cursor)?),
            )),

            EventType::Gtid => Ok((header, EventData::Gtid(GtidEvent::parse(&mut cursor)?))),

            EventType::GtidTagged => Ok((
                header,
                EventData::Gtid(GtidEvent::parse_tagged(&mut cursor)?),
            )),

            EventType::Query => Ok((header, EventData::Query(QueryEvent::parse(&mut cursor)?))),

            EventType::TableMap => {
                let include_year = signedness_includes_year(self.server_version.as_deref());
                let event_data =
                    TableMapEvent::parse_with_signedness_year(&mut cursor, include_year)?;
                self.table_map_event_by_table_id
                    .insert(event_data.table_id, event_data.clone());
                Ok((header, EventData::TableMap(event_data)))
            }

            EventType::WriteRows | EventType::ExtWriteRows => {
                let row_event_version = Self::get_row_event_version(&event_type);
                let event_data = WriteRowsEvent::parse(
                    &mut cursor,
                    &mut self.table_map_event_by_table_id,
                    row_event_version,
                )?;
                Ok((header, EventData::WriteRows(event_data)))
            }

            EventType::UpdateRows | EventType::ExtUpdateRows => {
                let row_event_version = Self::get_row_event_version(&event_type);
                let event_data = UpdateRowsEvent::parse(
                    &mut cursor,
                    &mut self.table_map_event_by_table_id,
                    row_event_version,
                )?;
                Ok((header, EventData::UpdateRows(event_data)))
            }

            EventType::DeleteRows | EventType::ExtDeleteRows => {
                let row_event_version = Self::get_row_event_version(&event_type);
                let event_data = DeleteRowsEvent::parse(
                    &mut cursor,
                    &mut self.table_map_event_by_table_id,
                    row_event_version,
                )?;
                Ok((header, EventData::DeleteRows(event_data)))
            }

            EventType::Xid => Ok((header, EventData::Xid(XidEvent::parse(&mut cursor)?))),

            EventType::XaPrepare => Ok((
                header,
                EventData::XaPrepare(XaPrepareEvent::parse(&mut cursor)?),
            )),

            EventType::TransactionPayload => Ok((
                header,
                EventData::TransactionPayload(TransactionPayloadEvent::parse_with_server_version(
                    &mut cursor,
                    self.server_version.clone(),
                )?),
            )),

            EventType::RowsQuery => Ok((
                header,
                EventData::RowsQuery(RowsQueryEvent::parse(&mut cursor)?),
            )),

            EventType::Rotate => Ok((header, EventData::Rotate(RotateEvent::parse(&mut cursor)?))),

            EventType::HeartBeat | EventType::HeartBeatV2 => Ok((header, EventData::HeartBeat)),

            _ => Ok((header, EventData::NotSupported)),
        }
    }

    fn read_event_data<S: Read + Seek>(
        &mut self,
        stream: &mut S,
        data_length: usize,
    ) -> Result<Vec<u8>, BinlogError> {
        // read data for current event
        let mut buf = vec![0u8; data_length];
        stream.read_exact(&mut buf)?;
        // skip checksum
        stream.seek(SeekFrom::Current(self.checksum_length as i64))?;
        Ok(buf)
    }

    fn get_row_event_version(event_type: &EventType) -> u8 {
        match event_type {
            EventType::ExtWriteRows | EventType::ExtUpdateRows | EventType::ExtDeleteRows => 2,
            _ => 1,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_file_and_slice_parsers_match() {
        for file in [
            include_bytes!("../tests/parse_file_tests/mysql-bin.000056").as_slice(),
            include_bytes!("../tests/parse_file_tests/mysql-bin.000057").as_slice(),
            include_bytes!("../tests/parse_file_tests/mysql-bin.000080").as_slice(),
            include_bytes!("../tests/parse_file_tests/mysql-bin.000084").as_slice(),
            include_bytes!("../tests/parse_file_tests/mysql-bin.000084-compressed").as_slice(),
            include_bytes!("../tests/parse_file_tests/mysql-bin.000084-no-checksum").as_slice(),
        ] {
            let new_parser = || BinlogParser::new(4);
            let mut reader = new_parser();
            let mut slice_reader = new_parser();
            let mut cursor = Cursor::new(file);
            reader.check_magic(&mut cursor).unwrap();
            while cursor.position() < file.len() as u64 {
                let start = cursor.position() as usize;
                let event = reader.next(&mut cursor).unwrap();
                let end = cursor.position() as usize;
                let slice_event = slice_reader.next_slice(&file[start..end]).unwrap();
                assert_eq!(
                    serde_json::to_value(event).unwrap(),
                    serde_json::to_value(slice_event).unwrap()
                );
            }
            assert_eq!(cursor.position(), file.len() as u64);
        }
    }

    #[test]
    fn test_anonymous_gtid_and_non_gtid_events_keep_existing_behavior() {
        let mut parser = BinlogParser::new(0);
        for kind in [34, 27] {
            let mut event = vec![0; 19];
            event[4] = kind;
            event[9] = 19;
            let (header, data) = parser.next_slice(&event).unwrap();
            assert_eq!(header.event_type, kind);
            if kind == 34 {
                assert!(matches!(data, EventData::NotSupported));
            } else {
                assert!(matches!(data, EventData::HeartBeat));
            }
        }
    }

    fn build_event(event_type: u8, body: &[u8]) -> Vec<u8> {
        let mut event = Vec::with_capacity(constants::EVENT_HEADER_LENGTH + body.len());
        event.extend_from_slice(&0u32.to_le_bytes()); // timestamp
        event.push(event_type);
        event.extend_from_slice(&1u32.to_le_bytes()); // server_id
        let event_length = (constants::EVENT_HEADER_LENGTH + body.len()) as u32;
        event.extend_from_slice(&event_length.to_le_bytes());
        event.extend_from_slice(&0u32.to_le_bytes()); // next_event_position
        event.extend_from_slice(&0u16.to_le_bytes()); // event_flags
        event.extend_from_slice(body);
        event
    }

    fn build_format_description_event(server_version: &str) -> Vec<u8> {
        let mut body = Vec::with_capacity(73);
        body.extend_from_slice(&4u16.to_le_bytes()); // binlog_version
        let mut version_buf = [0u8; 50];
        let bytes = server_version.as_bytes();
        version_buf[..bytes.len()].copy_from_slice(bytes);
        body.extend_from_slice(&version_buf);
        body.extend_from_slice(&0u32.to_le_bytes()); // create_timestamp
        body.push(constants::EVENT_HEADER_LENGTH as u8);
        // 15-byte post-header: offset 14 holds FormatDescription body length (72)
        let mut post_header = [0u8; EventType::FormatDescription as usize];
        post_header[EventType::FormatDescription as usize - 1] = 72;
        body.extend_from_slice(&post_header);
        body.push(0); // ChecksumType::None
        build_event(EventType::FormatDescription as u8, &body)
    }

    fn build_table_map_event_with_signedness(signedness_byte: u8) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&[1, 0, 0, 0, 0, 0]); // table_id = 1 (6 bytes LE)
        body.extend_from_slice(&0u16.to_le_bytes()); // flags
        body.push(2); // db len
        body.extend_from_slice(b"db\0");
        body.push(2); // table len
        body.extend_from_slice(b"tb\0");
        body.push(3); // column_count = 3
        body.extend_from_slice(&[13, 3, 3]); // YEAR, INT, INT
        body.push(0); // metadata_length
        body.push(0b0000_0111); // null_bits
        body.extend_from_slice(&[1, 1, signedness_byte]); // SIGNEDNESS TLV
        build_event(EventType::TableMap as u8, &body)
    }

    #[test]
    fn test_table_map_signedness_year_follows_format_description_server_version() {
        for (version, signedness_byte, expected) in [
            ("8.0.18", 0b0100_0000, vec![None, Some(true), Some(false)]),
            (
                "8.0.22",
                0b1010_0000,
                vec![Some(false), Some(true), Some(false)],
            ),
        ] {
            let mut parser = BinlogParser::new(0);
            let fde = build_format_description_event(version);
            let (_, data) = parser.next_slice(&fde).unwrap();
            assert!(matches!(data, EventData::FormatDescription(_)));
            assert!(parser
                .server_version
                .as_deref()
                .unwrap()
                .starts_with(version));

            let tme = build_table_map_event_with_signedness(signedness_byte);
            let (_, data) = parser.next_slice(&tme).unwrap();
            match data {
                EventData::TableMap(event) => {
                    let actual: Vec<Option<bool>> = event
                        .table_metadata
                        .unwrap()
                        .columns
                        .iter()
                        .map(|c| c.is_signed)
                        .collect();
                    assert_eq!(actual, expected, "version={version}");
                }
                other => panic!("expected TableMap event, got {other:?}"),
            }
        }
    }
}
