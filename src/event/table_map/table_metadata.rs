use std::io::{Cursor, Read};

use byteorder::ReadBytesExt;
use serde::{Deserialize, Serialize};

use crate::{
    binlog_error::BinlogError, column::column_type::ColumnType, ext::cursor_ext::CursorExt,
};

use super::{default_charset::DefaultCharset, metadata_type::MetadataType};

/// Contains metadata for a single table column.
#[derive(Clone, Debug, Deserialize, Serialize, Default)]
pub struct ColumnMetadata {
    /// Column name.
    pub column_name: Option<String>,

    /// Signedness of numeric column (`true` for signed, `false` for unsigned).
    pub is_signed: Option<bool>,

    /// Charset collation for character column.
    pub charset_collation: Option<u32>,

    /// String values for ENUM column.
    pub enum_string_values: Option<Vec<String>>,

    /// String values for SET column.
    pub set_string_values: Option<Vec<String>>,

    /// Real type for geometry column.
    pub geometry_type: Option<u32>,

    /// Whether this column is a simple primary key.
    pub is_simple_primary_key: Option<bool>,

    /// Primary key prefix length if this is a prefixed primary key.
    pub primary_key_prefix: Option<u32>,

    /// Charset collation for ENUM/SET column.
    pub enum_and_set_charset_collation: Option<u32>,

    /// Column visibility (for MySQL 8.0+ invisible columns).
    pub is_visible: Option<bool>,
}

/// Contains metadata for table columns.
/// Reference: https://dev.mysql.com/doc/dev/mysql-server/latest/classbinary__log_1_1Table__map__event.html
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TableMetadata {
    /// Default charset for character columns.
    pub default_charset: Option<DefaultCharset>,

    /// Default charset for ENUM and SET columns.
    pub enum_and_set_default_charset: Option<DefaultCharset>,

    /// Per-column metadata.
    pub columns: Vec<ColumnMetadata>,
}

impl TableMetadata {
    pub fn parse(
        cursor: &mut Cursor<impl AsRef<[u8]>>,
        column_types: &[u8],
        column_metas: &[u16],
    ) -> Result<Self, BinlogError> {
        Self::parse_with_signedness_year(cursor, column_types, column_metas, true)
    }

    pub(crate) fn parse_with_signedness_year(
        cursor: &mut Cursor<impl AsRef<[u8]>>,
        column_types: &[u8],
        column_metas: &[u16],
        include_year_in_signedness: bool,
    ) -> Result<Self, BinlogError> {
        // Initialize columns with default values
        let mut columns: Vec<ColumnMetadata> = (0..column_types.len())
            .map(|_| ColumnMetadata::default())
            .collect();

        let mut default_charset = None;
        let mut enum_and_set_default_charset = None;

        while cursor.available() > 0 {
            let metadata_type = MetadataType::from_code(cursor.read_u8()?)?;
            let metadata_length = cursor.read_packed_number()?;

            let mut metadata = vec![0u8; metadata_length];
            cursor.read_exact(&mut metadata)?;

            let mut buffer = Cursor::new(&metadata);
            match metadata_type {
                MetadataType::Signedness => {
                    let signedness_values = read_signedness_bitmap(
                        &mut buffer,
                        column_types,
                        include_year_in_signedness,
                    )?;
                    apply_signedness_to_columns(
                        &mut columns,
                        column_types,
                        &signedness_values,
                        include_year_in_signedness,
                    );
                }
                MetadataType::DefaultCharset => {
                    let parsed = parse_default_charset(&mut buffer)?;
                    apply_default_charset_to_columns(
                        &mut columns,
                        column_types,
                        column_metas,
                        &parsed,
                    );
                    default_charset = Some(parsed);
                }
                MetadataType::ColumnCharset => {
                    parse_column_charsets(&mut columns, &mut buffer, column_types, column_metas)?;
                }
                MetadataType::ColumnName => {
                    parse_column_names(&mut columns, &mut buffer)?;
                }
                MetadataType::SetStrValue => {
                    parse_set_string_values(&mut columns, &mut buffer, column_types, column_metas)?;
                }
                MetadataType::EnumStrValue => {
                    parse_enum_string_values(
                        &mut columns,
                        &mut buffer,
                        column_types,
                        column_metas,
                    )?;
                }
                MetadataType::GeometryType => {
                    parse_geometry_types(&mut columns, &mut buffer, column_types)?;
                }
                MetadataType::SimplePrimaryKey => {
                    parse_simple_primary_keys(&mut columns, &mut buffer)?;
                }
                MetadataType::PrimaryKeyWithPrefix => {
                    parse_primary_key_prefixes(&mut columns, &mut buffer)?;
                }
                MetadataType::EnumAndSetDefaultCharset => {
                    let parsed = parse_default_charset(&mut buffer)?;
                    apply_enum_and_set_default_charset_to_columns(
                        &mut columns,
                        column_types,
                        column_metas,
                        &parsed,
                    );
                    enum_and_set_default_charset = Some(parsed);
                }
                MetadataType::EnumAndSetColumnCharset => {
                    parse_enum_set_charsets(&mut columns, &mut buffer, column_types, column_metas)?;
                }
                MetadataType::ColumnVisibility => {
                    let visibility = read_bitmap_reverted(&mut buffer, column_types.len())?;
                    apply_column_visibility(&mut columns, &visibility);
                }
            }
        }

        Ok(Self {
            default_charset,
            enum_and_set_default_charset,
            columns,
        })
    }
}

fn parse_default_charset(
    cursor: &mut Cursor<impl AsRef<[u8]>>,
) -> Result<DefaultCharset, BinlogError> {
    let default_collation = cursor.read_packed_number()?;
    let mut charset_collations = Vec::new();
    while cursor.available() > 0 {
        let key = cursor.read_packed_number()? as u32;
        let value = cursor.read_packed_number()? as u32;
        charset_collations.push((key, value));
    }
    Ok(DefaultCharset::new(
        default_collation as u32,
        charset_collations,
    ))
}

pub(crate) fn read_bitmap_reverted(
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    bits_number: usize,
) -> Result<Vec<bool>, BinlogError> {
    let mut result = vec![false; bits_number];
    let bytes_number = (bits_number + 7) / 8;
    for i in 0..bytes_number {
        let value = cursor.read_u8()?;
        for y in 0..8 {
            let index = (i << 3) + y;
            if index == bits_number {
                break;
            }

            // The difference from read_bits is that bits are reverted
            result[index] = (value & (1 << (7 - y))) > 0;
        }
    }
    Ok(result)
}

// Helper functions for applying metadata to columns

fn read_signedness_bitmap(
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    column_types: &[u8],
    include_year: bool,
) -> Result<Vec<bool>, BinlogError> {
    let expected_bits = get_signedness_column_count(column_types, include_year);
    // Clamp to actual TLV payload length (matching libbinlogevents parse_signedness)
    // so older MySQL 8.0.x (pre-8.0.22) or variants never trigger UnexpectedEof.
    let available_bits = cursor.available().saturating_mul(8);
    read_bitmap_reverted(cursor, expected_bits.min(available_bits))
}

/// Applies the SIGNEDNESS bitmap to numeric columns.
/// Per MySQL protocol, bit = 1 means UNSIGNED and bit = 0 means SIGNED.
fn apply_signedness_to_columns(
    columns: &mut [ColumnMetadata],
    column_types: &[u8],
    unsigned_flags: &[bool],
    include_year: bool,
) {
    let mut signedness_index = 0;
    for (i, &column_type_code) in column_types.iter().enumerate() {
        let column_type = ColumnType::from_code(column_type_code);
        if is_signedness_column_type(column_type, include_year)
            && signedness_index < unsigned_flags.len()
        {
            columns[i].is_signed = Some(!unsigned_flags[signedness_index]);
            signedness_index += 1;
        }
    }
}

fn apply_default_charset_to_columns(
    columns: &mut [ColumnMetadata],
    column_types: &[u8],
    column_metas: &[u16],
    default_charset: &DefaultCharset,
) {
    let char_col_indices: Vec<usize> = column_types
        .iter()
        .zip(column_metas.iter())
        .enumerate()
        .filter(|(_, (&col_type, &col_meta))| is_charset_column(col_type, col_meta))
        .map(|(i, _)| i)
        .collect();

    for &col_idx in &char_col_indices {
        columns[col_idx].charset_collation = Some(default_charset.default_charset_collation);
    }

    for &(char_col_idx, collation) in &default_charset.charset_collations {
        if let Some(&col_idx) = char_col_indices.get(char_col_idx as usize) {
            columns[col_idx].charset_collation = Some(collation);
        }
    }
}

fn parse_column_charsets(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    column_types: &[u8],
    column_metas: &[u16],
) -> Result<(), BinlogError> {
    let mut char_col_indices = column_types
        .iter()
        .zip(column_metas.iter())
        .enumerate()
        .filter(|(_, (&col_type, &col_meta))| is_charset_column(col_type, col_meta))
        .map(|(i, _)| i);

    while cursor.available() > 0 {
        let charset = cursor.read_packed_number()? as u32;
        if let Some(col_idx) = char_col_indices.next() {
            columns[col_idx].charset_collation = Some(charset);
        }
    }
    Ok(())
}

fn parse_column_names(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
) -> Result<(), BinlogError> {
    let mut index = 0;
    while cursor.available() > 0 && index < columns.len() {
        let length = cursor.read_packed_number()?;
        let name = cursor.read_string(length)?;
        columns[index].column_name = Some(name);
        index += 1;
    }
    Ok(())
}

fn parse_set_string_values(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    column_types: &[u8],
    column_metas: &[u16],
) -> Result<(), BinlogError> {
    let mut set_column_index = 0;

    while cursor.available() > 0 {
        let length = cursor.read_packed_number()?;
        let mut values = Vec::new();
        for _ in 0..length {
            let str_length = cursor.read_packed_number()?;
            let value = cursor.read_string(str_length)?;
            values.push(value);
        }

        // Find the set_column_index-th SET column and apply values to it
        // SetStrValue metadata is provided in the order of columns that are actual SETs
        let mut current_set_index = 0;
        for i in 0..column_types.len() {
            if is_set_column(column_types[i], column_metas[i]) {
                if current_set_index == set_column_index {
                    columns[i].set_string_values = Some(values);
                    break;
                }
                current_set_index += 1;
            }
        }
        set_column_index += 1;
    }
    Ok(())
}

fn parse_enum_string_values(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    column_types: &[u8],
    column_metas: &[u16],
) -> Result<(), BinlogError> {
    let mut enum_column_index = 0;

    while cursor.available() > 0 {
        let length = cursor.read_packed_number()?;
        let mut values = Vec::new();
        for _ in 0..length {
            let str_length = cursor.read_packed_number()?;
            let value = cursor.read_string(str_length)?;
            values.push(value);
        }

        // Find the enum_column_index-th ENUM column and apply values to it
        // EnumStrValue metadata is provided in the order of columns that are actual ENUMs
        let mut current_enum_index = 0;
        for i in 0..column_types.len() {
            if is_enum_column(column_types[i], column_metas[i]) {
                if current_enum_index == enum_column_index {
                    columns[i].enum_string_values = Some(values);
                    break;
                }
                current_enum_index += 1;
            }
        }
        enum_column_index += 1;
    }
    Ok(())
}

fn parse_geometry_types(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    column_types: &[u8],
) -> Result<(), BinlogError> {
    let mut geometry_col_indices = column_types
        .iter()
        .enumerate()
        .filter(|(_, &col_type)| is_geometry_column(col_type))
        .map(|(i, _)| i);

    while cursor.available() > 0 {
        let geometry_type = cursor.read_packed_number()? as u32;
        if let Some(col_idx) = geometry_col_indices.next() {
            columns[col_idx].geometry_type = Some(geometry_type);
        }
    }
    Ok(())
}

fn parse_simple_primary_keys(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
) -> Result<(), BinlogError> {
    while cursor.available() > 0 {
        let pk_column = cursor.read_packed_number()?;
        if let Some(column) = columns.get_mut(pk_column) {
            column.is_simple_primary_key = Some(true);
        }
    }
    Ok(())
}

fn parse_primary_key_prefixes(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
) -> Result<(), BinlogError> {
    while cursor.available() > 0 {
        let column_index = cursor.read_packed_number()?;
        let prefix_length = cursor.read_packed_number()? as u32;
        if let Some(column) = columns.get_mut(column_index) {
            column.primary_key_prefix = Some(prefix_length);
        }
    }
    Ok(())
}

fn apply_enum_and_set_default_charset_to_columns(
    columns: &mut [ColumnMetadata],
    column_types: &[u8],
    column_metas: &[u16],
    default_charset: &DefaultCharset,
) {
    let enum_set_col_indices: Vec<usize> = column_types
        .iter()
        .zip(column_metas.iter())
        .enumerate()
        .filter(|(_, (&col_type, &col_meta))| is_enum_or_set_column(col_type, col_meta))
        .map(|(i, _)| i)
        .collect();

    for &col_idx in &enum_set_col_indices {
        columns[col_idx].enum_and_set_charset_collation =
            Some(default_charset.default_charset_collation);
    }

    for &(enum_set_idx, collation) in &default_charset.charset_collations {
        if let Some(&col_idx) = enum_set_col_indices.get(enum_set_idx as usize) {
            columns[col_idx].enum_and_set_charset_collation = Some(collation);
        }
    }
}

fn parse_enum_set_charsets(
    columns: &mut [ColumnMetadata],
    cursor: &mut Cursor<impl AsRef<[u8]>>,
    column_types: &[u8],
    column_metas: &[u16],
) -> Result<(), BinlogError> {
    let mut enum_set_col_indices = column_types
        .iter()
        .zip(column_metas.iter())
        .enumerate()
        .filter(|(_, (&col_type, &col_meta))| is_enum_or_set_column(col_type, col_meta))
        .map(|(i, _)| i);

    while cursor.available() > 0 {
        let charset = cursor.read_packed_number()? as u32;
        if let Some(col_idx) = enum_set_col_indices.next() {
            columns[col_idx].enum_and_set_charset_collation = Some(charset);
        }
    }
    Ok(())
}

fn apply_column_visibility(columns: &mut [ColumnMetadata], visibility: &[bool]) {
    for (i, &is_visible) in visibility.iter().enumerate().take(columns.len()) {
        columns[i].is_visible = Some(is_visible);
    }
}

/// Returns whether the server includes `MYSQL_TYPE_YEAR` in `SIGNEDNESS`.
///
/// MySQL 8.0.1-8.0.21 exclude `YEAR` from `is_numeric_type()` in `sql/field.h`,
/// while MySQL 8.0.22+ / 8.4+ (and MariaDB) include `YEAR`.
/// Defaults to `true` when `server_version` is absent or unparseable.
pub(crate) fn signedness_includes_year(server_version: Option<&str>) -> bool {
    let Some(version) = server_version
        .map(|v| v.trim_matches(|c: char| c == '\0' || c.is_ascii_whitespace()))
        .filter(|v| !v.is_empty())
    else {
        return true;
    };

    if version.to_ascii_lowercase().contains("mariadb") {
        return true;
    }

    let core = version.split(['-', ' ']).next().unwrap_or(version);
    let mut parts = core.split('.');
    let Some(major) = parts.next().and_then(|s| s.parse::<u32>().ok()) else {
        return true;
    };
    let Some(minor) = parts.next().and_then(|s| s.parse::<u32>().ok()) else {
        return true;
    };
    let patch = parts
        .next()
        .map(|s| {
            let digits: String = s.chars().take_while(|c| c.is_ascii_digit()).collect();
            digits.parse::<u32>().unwrap_or(0)
        })
        .unwrap_or(0);

    (major, minor, patch) >= (8, 0, 22)
}

fn is_signedness_column_type(column_type: ColumnType, include_year: bool) -> bool {
    match column_type {
        ColumnType::Tiny
        | ColumnType::Short
        | ColumnType::Int24
        | ColumnType::Long
        | ColumnType::LongLong
        | ColumnType::Float
        | ColumnType::Double
        | ColumnType::Decimal
        | ColumnType::NewDecimal => true,
        ColumnType::Year => include_year,
        _ => false,
    }
}

fn is_enum_column(column_type_code: u8, column_meta: u16) -> bool {
    if column_type_code == ColumnType::String as u8 {
        if let Ok((real_column_type, _)) =
            ColumnType::parse_string_column_meta(column_meta, column_type_code)
        {
            return real_column_type == ColumnType::Enum as u8;
        }
    }
    false
}

fn is_set_column(column_type_code: u8, column_meta: u16) -> bool {
    if column_type_code == ColumnType::String as u8 {
        if let Ok((real_column_type, _)) =
            ColumnType::parse_string_column_meta(column_meta, column_type_code)
        {
            return real_column_type == ColumnType::Set as u8;
        }
    }
    false
}

fn is_enum_or_set_column(column_type_code: u8, column_meta: u16) -> bool {
    is_enum_column(column_type_code, column_meta) || is_set_column(column_type_code, column_meta)
}

fn is_charset_column(column_type_code: u8, column_meta: u16) -> bool {
    match ColumnType::from_code(column_type_code) {
        ColumnType::String => !is_enum_or_set_column(column_type_code, column_meta),
        ColumnType::VarChar
        | ColumnType::VarString
        | ColumnType::TinyBlob
        | ColumnType::MediumBlob
        | ColumnType::LongBlob
        | ColumnType::Blob => true,
        _ => false,
    }
}

fn is_geometry_column(column_type_code: u8) -> bool {
    matches!(
        ColumnType::from_code(column_type_code),
        ColumnType::Geometry
    )
}

fn get_signedness_column_count(column_types: &[u8], include_year: bool) -> usize {
    column_types
        .iter()
        .filter(|&&code| is_signedness_column_type(ColumnType::from_code(code), include_year))
        .count()
}

#[cfg(test)]
pub(crate) fn get_numeric_column_count(column_types: &[u8]) -> Result<usize, BinlogError> {
    Ok(get_signedness_column_count(column_types, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn create_test_column_types() -> Vec<u8> {
        vec![
            1,   // MYSQL_TYPE_TINY (numeric, index 0)
            3,   // MYSQL_TYPE_LONG (numeric, index 1)
            4,   // MYSQL_TYPE_FLOAT (numeric, index 2)
            5,   // MYSQL_TYPE_DOUBLE (numeric, index 3)
            246, // MYSQL_TYPE_NEWDECIMAL (numeric, index 4)
            253, // MYSQL_TYPE_VAR_STRING (non-numeric, index 5)
            254, // MYSQL_TYPE_STRING (non-numeric, index 6)
        ]
    }

    fn create_test_column_metas() -> Vec<u16> {
        vec![
            0, // TINY - no metadata
            0, // LONG - no metadata
            0, // FLOAT - no metadata
            0, // DOUBLE - no metadata
            0, // NEWDECIMAL - no metadata
            0, // VAR_STRING - no metadata
            0, // STRING - no metadata
        ]
    }

    #[test]
    fn test_get_numeric_column_count() {
        let column_types = create_test_column_types();
        let count = get_numeric_column_count(&column_types).unwrap();
        // Should count TINY, LONG, FLOAT, DOUBLE, NEWDECIMAL = 5 numeric columns
        assert_eq!(count, 5);
    }

    #[test]
    fn test_parse_signedness_metadata() {
        // Create test data for signedness metadata
        let test_data = vec![
            1,          // MetadataType::Signedness
            1,          // Length of metadata (1 byte)
            0b11010000, // Signedness bitmap: bits 7,6,4 are 1 (unsigned), bits 5,3 are 0 (signed)
        ];

        let column_types = create_test_column_types();
        let column_metas = create_test_column_metas();
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        assert_eq!(result.columns.len(), 7); // Total columns

        // Check signedness for numeric columns only (bit = 1 -> unsigned, bit = 0 -> signed)
        assert_eq!(result.columns[0].is_signed, Some(false)); // TINY - bit 7 = 1 -> unsigned
        assert_eq!(result.columns[1].is_signed, Some(false)); // LONG - bit 6 = 1 -> unsigned
        assert_eq!(result.columns[2].is_signed, Some(true)); // FLOAT - bit 5 = 0 -> signed
        assert_eq!(result.columns[3].is_signed, Some(false)); // DOUBLE - bit 4 = 1 -> unsigned
        assert_eq!(result.columns[4].is_signed, Some(true)); // NEWDECIMAL - bit 3 = 0 -> signed

        // Non-numeric columns should not have signedness
        assert_eq!(result.columns[5].is_signed, None); // VAR_STRING
        assert_eq!(result.columns[6].is_signed, None); // STRING
    }

    #[test]
    fn test_parse_column_names_metadata() {
        // Create test data for column names metadata
        let test_data = vec![
            4, // MetadataType::ColumnName
            3, // Length of metadata (1 byte length + 2 bytes content)
            2, b'i', b'd', // First column name: "id"
        ];

        let column_types = create_test_column_types();
        let column_metas = create_test_column_metas();
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        assert_eq!(result.columns.len(), 7);

        // Only first column should have a name
        assert_eq!(result.columns[0].column_name, Some("id".to_string()));

        // Other columns should not have names
        for i in 1..7 {
            assert_eq!(result.columns[i].column_name, None);
        }
    }

    #[test]
    fn test_parse_default_charset_metadata() {
        // Create test data for default charset metadata
        let test_data = vec![
            2,  // MetadataType::DefaultCharset
            1,  // Length of metadata (just default collation)
            33, // Default collation (utf8_general_ci = 33)
        ];

        let column_types = create_test_column_types();
        let column_metas = create_test_column_metas();
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        assert!(result.default_charset.is_some());
        let default_charset = result.default_charset.unwrap();
        assert_eq!(default_charset.default_charset_collation, 33);
        assert_eq!(default_charset.charset_collations.len(), 0);

        // Numeric columns should remain None; character columns should receive default collation
        for col in &result.columns[0..5] {
            assert_eq!(col.charset_collation, None);
        }
        assert_eq!(result.columns[5].charset_collation, Some(33)); // VAR_STRING
        assert_eq!(result.columns[6].charset_collation, Some(33)); // STRING
    }

    #[test]
    fn test_parse_enum_string_values_metadata() {
        // Create test data for ENUM string values
        let test_data = vec![
            6, // MetadataType::EnumStrValue
            7, // Length of metadata (1 + 1 + 5 = 7)
            1, // Number of values for first enum
            5, b's', b'm', b'a', b'l', b'l', // "small"
        ];

        // Create column types with an actual ENUM column (String type with ENUM metadata)
        let column_types = vec![
            1,   // MYSQL_TYPE_TINY (numeric, index 0)
            254, // MYSQL_TYPE_STRING - this will be decoded as ENUM (index 1)
            3,   // MYSQL_TYPE_LONG (numeric, index 2)
        ];

        // Create column metadata with ENUM encoding for the String column
        // For ENUM: high byte = 247 (ColumnType::Enum), low byte = number of values
        let column_metas = vec![
            0,              // TINY - no metadata
            (247 << 8) | 1, // STRING with ENUM metadata (247 = ENUM type, 1 value)
            0,              // LONG - no metadata
        ];

        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        assert_eq!(result.columns.len(), 3);

        // First column (TINY) should not have enum values
        assert!(result.columns[0].enum_string_values.is_none());

        // Second column (ENUM) should have enum values
        assert!(result.columns[1].enum_string_values.is_some());
        let enum_values = result.columns[1].enum_string_values.as_ref().unwrap();
        assert_eq!(enum_values.len(), 1);
        assert_eq!(enum_values[0], "small");

        // Third column (LONG) should not have enum values
        assert!(result.columns[2].enum_string_values.is_none());
    }

    #[test]
    fn test_parse_multiple_metadata_types() {
        // Create test data with multiple metadata types
        let test_data = vec![
            // Signedness metadata
            1,          // MetadataType::Signedness
            1,          // Length
            0b10100000, // Bitmap (bit 7 and 5 set)
            // Column names metadata
            4, // MetadataType::ColumnName
            3, // Length (1 byte length + 2 bytes content)
            2, b'i', b'd', // "id"
        ];

        let column_types = create_test_column_types();
        let column_metas = create_test_column_metas();
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        assert_eq!(result.columns.len(), 7);

        // Check signedness was applied (bit = 1 -> unsigned, bit = 0 -> signed)
        assert_eq!(result.columns[0].is_signed, Some(false)); // TINY - bit 7 = 1 -> unsigned
        assert_eq!(result.columns[1].is_signed, Some(true)); // LONG - bit 6 = 0 -> signed
        assert_eq!(result.columns[2].is_signed, Some(false)); // FLOAT - bit 5 = 1 -> unsigned
        assert_eq!(result.columns[3].is_signed, Some(true)); // DOUBLE - bit 4 = 0 -> signed
        assert_eq!(result.columns[4].is_signed, Some(true)); // NEWDECIMAL - bit 3 = 0 -> signed

        // Check column name was applied
        assert_eq!(result.columns[0].column_name, Some("id".to_string()));
        assert_eq!(result.columns[1].column_name, None);
    }

    #[test]
    fn test_parse_empty_metadata() {
        let test_data = vec![];
        let column_types = create_test_column_types();
        let column_metas = create_test_column_metas();
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        // Should have all columns initialized but with no metadata
        assert_eq!(result.columns.len(), 7);
        assert!(result.default_charset.is_none());
        assert!(result.enum_and_set_default_charset.is_none());

        // All column metadata should be None
        for column in &result.columns {
            assert_eq!(column.column_name, None);
            assert_eq!(column.is_signed, None);
            assert_eq!(column.charset_collation, None);
            assert_eq!(column.enum_string_values, None);
            assert_eq!(column.set_string_values, None);
            assert_eq!(column.geometry_type, None);
            assert_eq!(column.is_simple_primary_key, None);
            assert_eq!(column.primary_key_prefix, None);
            assert_eq!(column.enum_and_set_charset_collation, None);
            assert_eq!(column.is_visible, None);
        }
    }

    #[test]
    fn test_read_bitmap_reverted() {
        // Test the bitmap reading with reverted bits
        let test_data = vec![0b11010000]; // Binary: 11010000
        let mut cursor = Cursor::new(&test_data);
        let result = read_bitmap_reverted(&mut cursor, 5).unwrap();

        assert_eq!(result.len(), 5);
        assert_eq!(result[0], true); // bit 7
        assert_eq!(result[1], true); // bit 6
        assert_eq!(result[2], false); // bit 5
        assert_eq!(result[3], true); // bit 4
        assert_eq!(result[4], false); // bit 3
    }

    #[test]
    fn test_column_metadata_creation() {
        let column = ColumnMetadata::default();
        assert_eq!(column.column_name, None);
        assert_eq!(column.is_signed, None);
        assert_eq!(column.charset_collation, None);
        assert_eq!(column.enum_string_values, None);
        assert_eq!(column.set_string_values, None);
        assert_eq!(column.geometry_type, None);
        assert_eq!(column.is_simple_primary_key, None);
        assert_eq!(column.primary_key_prefix, None);
        assert_eq!(column.enum_and_set_charset_collation, None);
        assert_eq!(column.is_visible, None);
    }

    fn create_mixed_test_columns() -> (Vec<u8>, Vec<u16>) {
        let column_types = vec![
            ColumnType::Long as u8,       // 0: INT (numeric #0)
            ColumnType::Long as u8,       // 1: INT UNSIGNED (numeric #1)
            ColumnType::VarChar as u8,    // 2: VARCHAR(64) (charset #0)
            ColumnType::String as u8,     // 3: ENUM('a', 'b') (enum/set #0)
            ColumnType::String as u8,     // 4: BINARY(16) (charset #1)
            ColumnType::Geometry as u8,   // 5: GEOMETRY (geometry #0)
            ColumnType::VarChar as u8,    // 6: VARBINARY(32) (charset #2)
            ColumnType::Json as u8,       // 7: JSON (none)
            ColumnType::Blob as u8,       // 8: TEXT (charset #3)
            ColumnType::String as u8,     // 9: SET('x', 'y') (enum/set #1)
            ColumnType::Blob as u8,       // 10: BLOB (charset #4)
            ColumnType::NewDecimal as u8, // 11: NEWDECIMAL UNSIGNED (numeric #2)
            ColumnType::Geometry as u8,   // 12: GEOMETRY (geometry #1)
        ];
        let column_metas = vec![
            0,                                       // 0: INT
            0,                                       // 1: INT UNSIGNED
            256,                                     // 2: VARCHAR(64)
            ((ColumnType::Enum as u16) << 8) | 1,    // 3: ENUM
            ((ColumnType::String as u16) << 8) | 16, // 4: BINARY(16)
            4,                                       // 5: GEOMETRY
            32,                                      // 6: VARBINARY(32)
            4,                                       // 7: JSON
            2,                                       // 8: TEXT
            ((ColumnType::Set as u16) << 8) | 1,     // 9: SET
            2,                                       // 10: BLOB
            (2 << 8) | 10,                           // 11: NEWDECIMAL(10, 2)
            4,                                       // 12: GEOMETRY
        ];
        (column_types, column_metas)
    }

    fn push_packed_number(buf: &mut Vec<u8>, value: u32) {
        if value < 251 {
            buf.push(value as u8);
        } else if value <= 0xffff {
            buf.push(0xfc);
            buf.extend_from_slice(&(value as u16).to_le_bytes());
        } else {
            panic!("test helper supports packed numbers up to 0xffff");
        }
    }

    fn build_tlv(meta_type: MetadataType, payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(payload.len() + 4);
        buf.push(meta_type as u8);
        push_packed_number(&mut buf, payload.len() as u32);
        buf.extend_from_slice(payload);
        buf
    }

    #[test]
    fn test_signedness_mixed_columns() {
        let (column_types, column_metas) = create_mixed_test_columns();
        // 3 numeric columns: col 0 signed (0), col 1 unsigned (1), col 11 unsigned (1)
        let test_data = build_tlv(MetadataType::Signedness, &[0b0110_0000]);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        let expected: Vec<Option<bool>> = (0..column_types.len())
            .map(|i| match i {
                0 => Some(true),
                1 | 11 => Some(false),
                _ => None,
            })
            .collect();
        let actual: Vec<Option<bool>> = result.columns.iter().map(|c| c.is_signed).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_default_charset_mixed_columns() {
        let (column_types, column_metas) = create_mixed_test_columns();
        // Default collation 255 (utf8mb4_0900_ai_ci) with overrides for char column indices 1, 2, 4 -> 63
        // plus an out-of-range index 99 that must be ignored safely.
        let mut payload = Vec::new();
        push_packed_number(&mut payload, 255);
        for &(char_col_idx, collation) in &[(1, 63), (2, 63), (4, 63), (99, 33)] {
            push_packed_number(&mut payload, char_col_idx);
            push_packed_number(&mut payload, collation);
        }
        let test_data = build_tlv(MetadataType::DefaultCharset, &payload);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        let raw = result.default_charset.as_ref().unwrap();
        assert_eq!(raw.default_charset_collation, 255);
        assert_eq!(
            raw.charset_collations,
            vec![(1, 63), (2, 63), (4, 63), (99, 33)]
        );

        let expected: Vec<Option<u32>> = (0..column_types.len())
            .map(|i| match i {
                2 | 8 => Some(255),
                4 | 6 | 10 => Some(63),
                _ => None,
            })
            .collect();
        let actual: Vec<Option<u32>> = result.columns.iter().map(|c| c.charset_collation).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_column_charset_mixed_columns() {
        let (column_types, column_metas) = create_mixed_test_columns();
        let mut payload = Vec::new();
        for &collation in &[45, 63, 63, 255, 63] {
            push_packed_number(&mut payload, collation);
        }
        let test_data = build_tlv(MetadataType::ColumnCharset, &payload);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        let expected: Vec<Option<u32>> = (0..column_types.len())
            .map(|i| match i {
                2 => Some(45),
                4 | 6 | 10 => Some(63),
                8 => Some(255),
                _ => None,
            })
            .collect();
        let actual: Vec<Option<u32>> = result.columns.iter().map(|c| c.charset_collation).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_enum_and_set_default_charset_mixed_columns() {
        let (column_types, column_metas) = create_mixed_test_columns();
        // Default collation 45 with override for enum/set index 1 -> 33, plus out-of-range index 5.
        let mut payload = Vec::new();
        push_packed_number(&mut payload, 45);
        for &(enum_set_idx, collation) in &[(1, 33), (5, 63)] {
            push_packed_number(&mut payload, enum_set_idx);
            push_packed_number(&mut payload, collation);
        }
        let test_data = build_tlv(MetadataType::EnumAndSetDefaultCharset, &payload);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        let raw = result.enum_and_set_default_charset.as_ref().unwrap();
        assert_eq!(raw.default_charset_collation, 45);
        assert_eq!(raw.charset_collations, vec![(1, 33), (5, 63)]);

        let expected: Vec<Option<u32>> = (0..column_types.len())
            .map(|i| match i {
                3 => Some(45),
                9 => Some(33),
                _ => None,
            })
            .collect();
        let actual: Vec<Option<u32>> = result
            .columns
            .iter()
            .map(|c| c.enum_and_set_charset_collation)
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_enum_and_set_column_charset_mixed_columns() {
        let (column_types, column_metas) = create_mixed_test_columns();
        let mut payload = Vec::new();
        for &collation in &[45, 255] {
            push_packed_number(&mut payload, collation);
        }
        let test_data = build_tlv(MetadataType::EnumAndSetColumnCharset, &payload);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        let expected: Vec<Option<u32>> = (0..column_types.len())
            .map(|i| match i {
                3 => Some(45),
                9 => Some(255),
                _ => None,
            })
            .collect();
        let actual: Vec<Option<u32>> = result
            .columns
            .iter()
            .map(|c| c.enum_and_set_charset_collation)
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_geometry_type_mixed_columns() {
        let (column_types, column_metas) = create_mixed_test_columns();
        let test_data = build_tlv(MetadataType::GeometryType, &[1, 3]);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse(&mut cursor, &column_types, &column_metas).unwrap();

        let expected: Vec<Option<u32>> = (0..column_types.len())
            .map(|i| match i {
                5 => Some(1),
                12 => Some(3),
                _ => None,
            })
            .collect();
        let actual: Vec<Option<u32>> = result.columns.iter().map(|c| c.geometry_type).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_signedness_includes_year_version_detection() {
        assert!(signedness_includes_year(None));
        assert!(signedness_includes_year(Some("")));
        assert!(!signedness_includes_year(Some("8.0.18\0\0\0")));
        assert!(!signedness_includes_year(Some("8.0.18-log")));
        assert!(!signedness_includes_year(Some("8.0.21-commercial")));
        assert!(signedness_includes_year(Some("8.0.22")));
        assert!(signedness_includes_year(Some("8.0.23")));
        assert!(signedness_includes_year(Some("8.0.36-0ubuntu0")));
        assert!(signedness_includes_year(Some("8.4.13")));
        assert!(signedness_includes_year(Some("9.0.1")));
        assert!(signedness_includes_year(Some("10.5.12-MariaDB-log")));
    }

    #[test]
    fn test_signedness_with_year_column() {
        let column_types = vec![
            ColumnType::Year as u8,       // 0: YEAR
            ColumnType::Long as u8,       // 1: INT
            ColumnType::Long as u8,       // 2: INT UNSIGNED
            ColumnType::VarChar as u8,    // 3: VARCHAR (not in bitmap)
            ColumnType::NewDecimal as u8, // 4: NEWDECIMAL
        ];
        let column_metas = vec![0, 0, 0, 256, (2 << 8) | 10];

        // 1) MySQL 8.0.22+ / 8.4+: YEAR occupies a bit in SIGNEDNESS.
        assert_eq!(get_signedness_column_count(&column_types, true), 4);
        let test_data = build_tlv(MetadataType::Signedness, &[0b1010_0000]);
        let mut cursor = Cursor::new(&test_data);
        let result = TableMetadata::parse_with_signedness_year(
            &mut cursor,
            &column_types,
            &column_metas,
            true,
        )
        .unwrap();
        let actual: Vec<Option<bool>> = result.columns.iter().map(|c| c.is_signed).collect();
        assert_eq!(
            actual,
            vec![Some(false), Some(true), Some(false), None, Some(true)]
        );

        // 8 -> 9 numeric column byte-boundary case (MySQL 8.0.22+): YEAR + 8 INT (2-byte bitmap).
        let mut boundary_types = vec![ColumnType::Year as u8];
        boundary_types.resize(9, ColumnType::Long as u8);
        let boundary_metas = vec![0; 9];
        assert_eq!(get_signedness_column_count(&boundary_types, true), 9);

        let boundary_data = build_tlv(MetadataType::Signedness, &[0b1010_1010, 0b1000_0000]);
        let mut cursor = Cursor::new(&boundary_data);
        let result = TableMetadata::parse_with_signedness_year(
            &mut cursor,
            &boundary_types,
            &boundary_metas,
            true,
        )
        .unwrap();
        let actual: Vec<Option<bool>> = result.columns.iter().map(|c| c.is_signed).collect();
        assert_eq!(
            actual,
            vec![
                Some(false), // 0: YEAR (byte 0 bit 7 = 1)
                Some(true),  // 1: INT (byte 0 bit 6 = 0)
                Some(false), // 2: INT (byte 0 bit 5 = 1)
                Some(true),  // 3: INT (byte 0 bit 4 = 0)
                Some(false), // 4: INT (byte 0 bit 3 = 1)
                Some(true),  // 5: INT (byte 0 bit 2 = 0)
                Some(false), // 6: INT (byte 0 bit 1 = 1)
                Some(true),  // 7: INT (byte 0 bit 0 = 0)
                Some(false), // 8: INT (byte 1 bit 7 = 1)
            ]
        );

        // 2) MySQL 8.0.1-8.0.21 (e.g. 8.0.18): YEAR does NOT occupy a bit in SIGNEDNESS.
        assert_eq!(get_signedness_column_count(&column_types, false), 3);
        let legacy_data = build_tlv(MetadataType::Signedness, &[0b0100_0000]);
        let mut cursor = Cursor::new(&legacy_data);
        let result = TableMetadata::parse_with_signedness_year(
            &mut cursor,
            &column_types,
            &column_metas,
            false,
        )
        .unwrap();
        let actual: Vec<Option<bool>> = result.columns.iter().map(|c| c.is_signed).collect();
        assert_eq!(
            actual,
            vec![None, Some(true), Some(false), None, Some(true)]
        );

        // YEAR + 8 INT on MySQL 8.0.18: server writes 1 byte for the 8 INT columns.
        assert_eq!(get_signedness_column_count(&boundary_types, false), 8);
        let legacy_boundary_data = build_tlv(MetadataType::Signedness, &[0b0101_0101]);
        let mut cursor = Cursor::new(&legacy_boundary_data);
        let result = TableMetadata::parse_with_signedness_year(
            &mut cursor,
            &boundary_types,
            &boundary_metas,
            false,
        )
        .unwrap();
        let actual: Vec<Option<bool>> = result.columns.iter().map(|c| c.is_signed).collect();
        assert_eq!(
            actual,
            vec![
                None,        // 0: YEAR (omitted in 8.0.1-8.0.21)
                Some(true),  // 1: INT (byte 0 bit 7 = 0)
                Some(false), // 2: INT (byte 0 bit 6 = 1)
                Some(true),  // 3: INT (byte 0 bit 5 = 0)
                Some(false), // 4: INT (byte 0 bit 4 = 1)
                Some(true),  // 5: INT (byte 0 bit 3 = 0)
                Some(false), // 6: INT (byte 0 bit 2 = 1)
                Some(true),  // 7: INT (byte 0 bit 1 = 0)
                Some(false), // 8: INT (byte 0 bit 0 = 1)
            ]
        );

        // 3) Defensive TLV clamping: even if include_year=true, a 1-byte payload must not EOF.
        let mut cursor = Cursor::new(&legacy_boundary_data);
        let result = TableMetadata::parse_with_signedness_year(
            &mut cursor,
            &boundary_types,
            &boundary_metas,
            true,
        )
        .unwrap();
        let actual: Vec<Option<bool>> = result.columns.iter().map(|c| c.is_signed).collect();
        assert_eq!(
            actual,
            vec![
                Some(true),  // 0: bit 7 = 0
                Some(false), // 1: bit 6 = 1
                Some(true),  // 2: bit 5 = 0
                Some(false), // 3: bit 4 = 1
                Some(true),  // 4: bit 3 = 0
                Some(false), // 5: bit 2 = 1
                Some(true),  // 6: bit 1 = 0
                Some(false), // 7: bit 0 = 1
                None,        // 8: no second byte in TLV payload
            ]
        );
    }
}
