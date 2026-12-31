use std::io::Cursor;

use serde::{Deserialize, Serialize};

use crate::{
    binlog_error::BinlogError,
    column::{column_type::ColumnType, column_value::ColumnValue},
    ext::cursor_ext::CursorExt,
};

use super::table_map_event::TableMapEvent;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct RowEvent {
    pub column_values: Vec<ColumnValue>,
}

impl RowEvent {
    #[allow(clippy::needless_range_loop)]
    pub fn parse(
        cursor: &mut Cursor<impl AsRef<[u8]>>,
        table_map_event: &TableMapEvent,
        included_columns: &[bool],
    ) -> Result<Self, BinlogError> {
        let included_column_count = included_columns
            .iter()
            .filter(|&&included| included)
            .count();
        let null_columns = cursor.read_bits(included_column_count, false)?;
        let mut column_values = Vec::with_capacity(table_map_event.column_types.len());
        let mut skipped_column_count = 0;
        for i in 0..table_map_event.column_types.len() {
            if !included_columns[i] {
                skipped_column_count += 1;
                column_values.push(ColumnValue::None);
                continue;
            }

            let index = i - skipped_column_count;
            if null_columns[index] {
                column_values.push(ColumnValue::None);
                continue;
            }

            let column_meta = table_map_event.column_metas[i];
            let mut column_type = table_map_event.column_types[i];
            let mut column_length = column_meta;

            if column_type == ColumnType::String as u8 && column_meta >= 256 {
                (column_type, column_length) =
                    ColumnType::parse_string_column_meta(column_meta, column_type)?;
            }

            let col_value = ColumnValue::parse(
                cursor,
                ColumnType::from_code(column_type),
                column_meta,
                column_length,
            )?;
            column_values.push(col_value);
        }

        Ok(Self { column_values })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::event::{
        delete_rows_event::DeleteRowsEvent, update_rows_event::UpdateRowsEvent,
        write_rows_event::WriteRowsEvent,
    };

    fn make_table_map(column_count: usize) -> TableMapEvent {
        TableMapEvent {
            table_id: 1,
            database_name: "test_db".to_string(),
            table_name: "test_table".to_string(),
            column_types: vec![ColumnType::Tiny as u8; column_count],
            column_metas: vec![0; column_count],
            null_bits: vec![true; column_count],
            table_metadata: None,
        }
    }

    #[test]
    fn test_parse_17_columns_missing_last_column() {
        let table_map = make_table_map(17);
        let mut included_columns = vec![true; 17];
        included_columns[16] = false;

        // 16 included columns -> 2-byte NULL bitmap (crosses 2/3-byte boundary).
        // Mark included columns 1 and 15 as NULL.
        let mut payload = vec![0x02, 0x80];
        let mut expected = vec![ColumnValue::None; 17];
        for (i, slot) in expected.iter_mut().enumerate().take(16) {
            if i == 1 || i == 15 {
                continue;
            }
            let val = 10 + i as i8;
            payload.push(val as u8);
            *slot = ColumnValue::Tiny(val);
        }

        let mut cursor = Cursor::new(payload);
        let row = RowEvent::parse(&mut cursor, &table_map, &included_columns).unwrap();

        assert_eq!(cursor.position(), 16);
        assert_eq!(row.column_values.len(), 17);
        assert_eq!(row.column_values, expected);
    }

    #[test]
    fn test_parse_17_columns_missing_middle_column() {
        let table_map = make_table_map(17);
        let mut included_columns = vec![true; 17];
        included_columns[3] = false;

        // 16 included columns -> 2-byte NULL bitmap.
        // Table col 2 -> included index 2 (0x04)
        // Table col 4 -> included index 3 (0x08)
        // Table col 16 -> included index 15 (0x80 in byte 1)
        let mut payload = vec![0x0c, 0x80];
        let mut expected = vec![ColumnValue::None; 17];
        for (i, slot) in expected.iter_mut().enumerate() {
            if matches!(i, 2 | 3 | 4 | 16) {
                continue;
            }
            let val = 20 + i as i8;
            payload.push(val as u8);
            *slot = ColumnValue::Tiny(val);
        }

        let mut cursor = Cursor::new(payload);
        let row = RowEvent::parse(&mut cursor, &table_map, &included_columns).unwrap();

        assert_eq!(cursor.position(), 15);
        assert_eq!(row.column_values, expected);
    }

    #[test]
    fn test_parse_17_columns_all_included() {
        let table_map = make_table_map(17);
        let included_columns = vec![true; 17];

        // 17 included columns -> 3-byte NULL bitmap.
        // Mark columns 0 and 16 as NULL.
        let mut payload = vec![0x01, 0x00, 0x01];
        let mut expected = vec![ColumnValue::None; 17];
        for (i, slot) in expected.iter_mut().enumerate().take(16).skip(1) {
            let val = i as i8;
            payload.push(val as u8);
            *slot = ColumnValue::Tiny(val);
        }

        let mut cursor = Cursor::new(payload);
        let row = RowEvent::parse(&mut cursor, &table_map, &included_columns).unwrap();

        assert_eq!(cursor.position(), 18);
        assert_eq!(row.column_values, expected);
    }

    #[test]
    fn test_parse_multiple_rows_sequentially_with_partial_columns() {
        let table_map = make_table_map(17);
        let mut included_columns = vec![true; 17];
        included_columns[16] = false;

        let mut payload = Vec::new();
        // Row 1: col 0 NULL, cols 1..=15 have values 1..=15 (17 bytes total).
        payload.extend_from_slice(&[0x01, 0x00]);
        let mut expected_row1 = vec![ColumnValue::None; 17];
        for (i, slot) in expected_row1.iter_mut().enumerate().take(16).skip(1) {
            let val = i as i8;
            payload.push(val as u8);
            *slot = ColumnValue::Tiny(val);
        }

        // Row 2: col 15 NULL, cols 0..=14 have values 100..=114 (17 bytes total).
        payload.extend_from_slice(&[0x00, 0x80]);
        let mut expected_row2 = vec![ColumnValue::None; 17];
        for (i, slot) in expected_row2.iter_mut().enumerate().take(15) {
            let val = 100 + i as i8;
            payload.push(val as u8);
            *slot = ColumnValue::Tiny(val);
        }

        let mut cursor = Cursor::new(payload);
        let row1 = RowEvent::parse(&mut cursor, &table_map, &included_columns).unwrap();
        assert_eq!(cursor.position(), 17);
        assert_eq!(row1.column_values, expected_row1);

        let row2 = RowEvent::parse(&mut cursor, &table_map, &included_columns).unwrap();
        assert_eq!(cursor.position(), 34);
        assert_eq!(row2.column_values, expected_row2);
    }

    #[test]
    fn test_parse_zero_and_single_included_columns() {
        let table_map = make_table_map(17);

        // Case 1: 0 included columns -> 0-byte NULL bitmap, sentinel byte left unread.
        let none_included = vec![false; 17];
        let mut cursor = Cursor::new(vec![0x7f]);
        let row = RowEvent::parse(&mut cursor, &table_map, &none_included).unwrap();
        assert_eq!(cursor.position(), 0);
        assert_eq!(row.column_values, vec![ColumnValue::None; 17]);

        // Case 2: 1 included column, non-NULL (sparse columns-present bitmap).
        let mut one_included = vec![false; 17];
        one_included[10] = true;
        let mut cursor = Cursor::new(vec![0x00, 42]);
        let row = RowEvent::parse(&mut cursor, &table_map, &one_included).unwrap();
        assert_eq!(cursor.position(), 2);
        let mut expected = vec![ColumnValue::None; 17];
        expected[10] = ColumnValue::Tiny(42);
        assert_eq!(row.column_values, expected);

        // Case 3: 1 included column, NULL.
        let mut cursor = Cursor::new(vec![0x01]);
        let row = RowEvent::parse(&mut cursor, &table_map, &one_included).unwrap();
        assert_eq!(cursor.position(), 1);
        assert_eq!(row.column_values, vec![ColumnValue::None; 17]);
    }

    #[test]
    fn test_write_rows_event_rejects_zero_included_columns_with_trailing_bytes() {
        let mut table_maps = HashMap::from([(1, make_table_map(17))]);
        // v1 header: table_id=1 (6 bytes LE), flags=0 (2 bytes), column_count=17,
        // included_columns=[0, 0, 0] (all false), plus trailing byte 0x00.
        let payload = vec![1, 0, 0, 0, 0, 0, 0, 0, 17, 0, 0, 0, 0];
        let mut cursor = Cursor::new(payload);

        let err = WriteRowsEvent::parse(&mut cursor, &mut table_maps, 1).unwrap_err();
        assert!(
            matches!(err, BinlogError::UnexpectedData(msg) if msg.contains("(table_id=1, table=test_db.test_table)"))
        );
    }

    #[test]
    fn test_delete_rows_event_rejects_zero_included_columns_with_trailing_bytes() {
        let mut table_maps = HashMap::from([(1, make_table_map(17))]);
        let payload = vec![1, 0, 0, 0, 0, 0, 0, 0, 17, 0, 0, 0, 0];
        let mut cursor = Cursor::new(payload);

        let err = DeleteRowsEvent::parse(&mut cursor, &mut table_maps, 1).unwrap_err();
        assert!(
            matches!(err, BinlogError::UnexpectedData(msg) if msg.contains("(table_id=1, table=test_db.test_table)"))
        );
    }

    #[test]
    fn test_update_rows_event_rejects_empty_before_and_after_with_trailing_bytes() {
        let mut table_maps = HashMap::from([(1, make_table_map(17))]);
        // v1 header: table_id=1 (6 bytes LE), flags=0 (2 bytes), column_count=17,
        // included_columns_before=[0, 0, 0], included_columns_after=[0, 0, 0],
        // plus trailing byte 0x00.
        let payload = vec![1, 0, 0, 0, 0, 0, 0, 0, 17, 0, 0, 0, 0, 0, 0, 0];
        let mut cursor = Cursor::new(payload);

        let err = UpdateRowsEvent::parse(&mut cursor, &mut table_maps, 1).unwrap_err();
        assert!(
            matches!(err, BinlogError::UnexpectedData(msg) if msg.contains("(table_id=1, table=test_db.test_table)"))
        );
    }

    #[test]
    fn test_update_rows_event_allows_one_empty_image_when_other_advances() {
        let mut table_maps = HashMap::from([(1, make_table_map(17))]);
        // before includes col 0 ([0x01, 0x00, 0x00]), after includes no columns ([0, 0, 0]).
        // Row payload: before NULL bitmap [0x00] + Tiny(42), after consumes 0 bytes.
        let payload = vec![1, 0, 0, 0, 0, 0, 0, 0, 17, 0x01, 0, 0, 0, 0, 0, 0x00, 42];
        let payload_len = payload.len() as u64;
        let mut cursor = Cursor::new(payload);

        let event = UpdateRowsEvent::parse(&mut cursor, &mut table_maps, 1).unwrap();
        assert_eq!(cursor.position(), payload_len);
        assert_eq!(event.rows.len(), 1);

        let mut expected_before = vec![ColumnValue::None; 17];
        expected_before[0] = ColumnValue::Tiny(42);
        assert_eq!(event.rows[0].0.column_values, expected_before);
        assert_eq!(event.rows[0].1.column_values, vec![ColumnValue::None; 17]);
    }
}
