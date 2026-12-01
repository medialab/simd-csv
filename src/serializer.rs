// NOTE: currently this code is very much a variation of the `Writer`. I might
// factorize later, but this could prove tedious because of the `Writer` field
// count validation etc.
use std::io::Write;

use memchr::memchr;

use crate::error;
use crate::records::{ByteRecord, ZeroCopyByteRecord};

/// Builds a [`Serializer`] with given configuration.
pub struct SerializerBuilder {
    delimiter: u8,
    quote: u8,
    crlf: bool,
}

impl Default for SerializerBuilder {
    fn default() -> Self {
        Self {
            delimiter: b',',
            quote: b'"',
            crlf: false,
        }
    }
}

impl SerializerBuilder {
    /// Create a new [`SerializerBuilder`] with default configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the delimiter to be used by the created [`Serializer`].
    ///
    /// This delimiter must be a single byte.
    ///
    /// Will default to a comma.
    pub fn delimiter(&mut self, delimiter: u8) -> &mut Self {
        self.delimiter = delimiter;
        self
    }

    /// Set the quote char to be used by the created [`Serializer`].
    ///
    /// This char must be a single byte.
    ///
    /// Will default to a double quote.
    pub fn quote(&mut self, quote: u8) -> &mut Self {
        self.quote = quote;
        self
    }

    /// Indicate that the created [`Serializer`] should use CRLF newlines.
    pub fn crlf_newlines(&mut self, yes: bool) -> &mut Self {
        self.crlf = yes;
        self
    }

    /// Create a new [`Serializer`].
    pub fn build(&self) -> Serializer {
        let mut must_quote = [false; 256];
        must_quote[b'\r' as usize] = true;
        must_quote[b'\n' as usize] = true;
        must_quote[self.delimiter as usize] = true;
        must_quote[self.quote as usize] = true;

        Serializer {
            delimiter: self.delimiter,
            quote: self.quote,
            line_terminator: if self.crlf { b"\r\n" } else { b"\n" },
            must_quote,
        }
    }
}

/// An already configured CSV serializer.
///
/// # Configuration
///
/// To configure a [`Serializer`], if you need a custom delimiter for instance of if
/// you want to tweak the size of the inner buffer. Check out the
/// [`SerializerBuilder`].
pub struct Serializer {
    delimiter: u8,
    quote: u8,
    line_terminator: &'static [u8],
    must_quote: [bool; 256],
}

impl Default for Serializer {
    /// Create a new serializer with default configuration.
    fn default() -> Self {
        SerializerBuilder::new().build()
    }
}

impl Serializer {
    /// Write the given "record" while foregoing any quoting/escaping.
    ///
    /// This method accepts any item implementing [`IntoIterator`] and yielding
    /// references to byte slices.
    ///
    /// **BEWARE**: if written data needed escaping, invalid CSV will be
    /// written!
    ///
    /// Only use this method when you can guarantee you are doing the right
    /// thing and want the extra performance.
    pub fn write_record_no_quoting<I, T, W: Write>(
        &self,
        record: I,
        writer: &mut W,
    ) -> error::Result<()>
    where
        I: IntoIterator<Item = T>,
        T: AsRef<[u8]>,
    {
        let mut written: usize = 0;
        let mut empty = false;

        for cell in record.into_iter() {
            if written > 0 {
                writer.write_all(&[self.delimiter])?;
            }

            let cell = cell.as_ref();

            if cell.is_empty() {
                empty = true;
            }

            writer.write_all(cell)?;

            written += 1;
        }

        if written == 1 && empty {
            writer.write_all(&[self.quote, self.quote])?;
        }

        writer.write_all(self.line_terminator)?;

        Ok(())
    }

    /// Write the given [`ByteRecord`] while foregoing any quoting/escaping.
    ///
    /// **BEWARE**: if written data needed escaping, invalid CSV will be
    /// written!
    ///
    /// Only use this method when you can guarantee you are doing the right
    /// thing and want the extra performance.
    #[inline(always)]
    pub fn write_byte_record_no_quoting<W: Write>(
        &self,
        record: &ByteRecord,
        writer: &mut W,
    ) -> error::Result<()> {
        self.write_record_no_quoting(record.iter(), writer)
    }

    #[inline]
    pub fn should_quote(&self, mut cell: &[u8]) -> bool {
        // This strategy comes directly from `rust-csv`
        // Using SIMD or SWAR here seems always counter-productive since
        // we need to test cells one by one.
        let mut yes = false;
        while !yes && cell.len() >= 8 {
            yes = self.must_quote[cell[0] as usize]
                || self.must_quote[cell[1] as usize]
                || self.must_quote[cell[2] as usize]
                || self.must_quote[cell[3] as usize]
                || self.must_quote[cell[4] as usize]
                || self.must_quote[cell[5] as usize]
                || self.must_quote[cell[6] as usize]
                || self.must_quote[cell[7] as usize];
            cell = &cell[8..];
        }
        yes || cell.iter().any(|&b| self.must_quote[b as usize])
    }

    fn write_quoted_cell<W: Write>(&self, cell: &[u8], writer: &mut W) -> error::Result<()> {
        writer.write_all(&[self.quote])?;

        let mut i: usize = 0;

        if cell.len() < 8 {
            while i < cell.len() {
                match cell[i..].iter().copied().position(|b| b == self.quote) {
                    None => {
                        writer.write_all(&cell[i..])?;
                        break;
                    }
                    Some(offset) => {
                        writer.write_all(&cell[i..i + offset + 1])?;
                        writer.write_all(&[self.quote])?;
                        i += offset + 1;
                    }
                }
            }
        } else {
            while i < cell.len() {
                match memchr(self.quote, &cell[i..]) {
                    None => {
                        writer.write_all(&cell[i..])?;
                        break;
                    }
                    Some(offset) => {
                        writer.write_all(&cell[i..i + offset + 1])?;
                        writer.write_all(&[self.quote])?;
                        i += offset + 1;
                    }
                };
            }
        }

        writer.write_all(&[self.quote])?;

        Ok(())
    }

    /// Write the given "record".
    ///
    /// This method accepts any item implementing [`IntoIterator`] and yielding
    /// references to byte slices.
    pub fn write_record<I, T, W: Write>(&self, record: I, writer: &mut W) -> error::Result<()>
    where
        I: IntoIterator<Item = T>,
        T: AsRef<[u8]>,
    {
        let mut written: usize = 0;
        let mut empty = false;

        for cell in record.into_iter() {
            if written > 0 {
                writer.write_all(&[self.delimiter])?;
            }

            let cell = cell.as_ref();

            if cell.is_empty() {
                empty = true;
            }

            if self.should_quote(cell) {
                self.write_quoted_cell(cell, writer)?;
            } else {
                writer.write_all(cell)?;
            }

            written += 1;
        }

        if written == 1 && empty {
            writer.write_all(&[self.quote, self.quote])?;
        }

        writer.write_all(self.line_terminator)?;

        Ok(())
    }

    /// Write the given [`ByteRecord`].
    #[inline(always)]
    pub fn write_byte_record<W: Write>(
        &self,
        record: &ByteRecord,
        writer: &mut W,
    ) -> error::Result<()> {
        self.write_record(record.iter(), writer)
    }

    /// Write the given [`ZeroCopyByteRecord`] using a fast path if reader & writer
    /// have matching delimiter & quote.
    ///
    /// A [`ZeroCopyByteRecord`] keeps track of its quote, but not the delimiter so
    /// this one must be provided to the method.

    // NOTE: since a `ZeroCopyByteRecord` can only be parsed and constructed privately
    // by this crate, we don't have to check emptiness like with other method since
    // a single empty column will already be correctly represented by `""`.
    #[inline]
    pub fn write_zero_copy_byte_record<W: Write>(
        &self,
        delimiter: u8,
        record: &ZeroCopyByteRecord,
        writer: &mut W,
    ) -> error::Result<()> {
        if self.delimiter == delimiter && record.quote == self.quote {
            writer.write_all(record.as_slice())?;
            writer.write_all(self.line_terminator)?;
        } else {
            self.write_record(record.unescaped_iter(), writer)?;
        }

        Ok(())
    }

    /// Same as [`Self::write_zero_copy_byte_record`], but only write the
    /// given selection of cell indices.
    #[inline]
    pub fn write_zero_copy_byte_record_indices<W: Write>(
        &self,
        delimiter: u8,
        record: &ZeroCopyByteRecord,
        indices: &[usize],
        writer: &mut W,
    ) -> error::Result<()> {
        if self.delimiter == delimiter && record.quote == self.quote {
            self.write_record_no_quoting(indices.iter().copied().map(|i| &record[i]), writer)?;
        } else {
            self.write_record(
                indices.iter().copied().map(|i| record.unescape(i).unwrap()),
                writer,
            )?;
        }

        Ok(())
    }

    /// Write the given byte slice, as-is, without quoting/escaping, with an
    /// added newline.
    ///
    /// **BEWARE**: if written data needed escaping, invalid CSV will be
    /// written!
    ///
    /// **BEWARE**: the number of fields won't be validated by this method, even
    /// if the writer is not flexible!
    ///
    /// This method can typically be used with slices yielded by
    /// [`Splitter.split_record`](crate::Splitter::split_record).
    #[inline(always)]
    pub fn write_splitted_record<W: Write>(
        &self,
        record: &[u8],
        writer: &mut W,
    ) -> error::Result<()> {
        writer.write_all(record)?;
        writer.write_all(self.line_terminator)?;

        Ok(())
    }

    #[inline(always)]
    pub fn fields_serializer(&self) -> FieldsSerializer<'_> {
        FieldsSerializer::new(self)
    }
}

/// A fieldwise serializer wrapping a [`Serializer`] reference.
pub struct FieldsSerializer<'a> {
    inner: &'a Serializer,
    written: usize,
    empty: bool,
}

impl<'a> FieldsSerializer<'a> {
    fn new(inner: &'a Serializer) -> Self {
        Self {
            inner,
            written: 0,
            empty: false,
        }
    }

    #[inline(always)]
    fn emit_delimiter<W: Write>(&mut self, writer: &mut W) -> error::Result<()> {
        if self.written > 0 {
            writer.write_all(&[self.inner.delimiter])?;
        }

        Ok(())
    }

    pub fn write_field_no_quoting<F: AsRef<[u8]>, W: Write>(
        &mut self,
        field: F,
        writer: &mut W,
    ) -> error::Result<()> {
        self.emit_delimiter(writer)?;

        let cell = field.as_ref();

        if cell.is_empty() {
            self.empty = true;
        }

        writer.write_all(cell)?;

        self.written += 1;

        Ok(())
    }

    pub fn write_field<F: AsRef<[u8]>, W: Write>(
        &mut self,
        field: F,
        writer: &mut W,
    ) -> error::Result<()> {
        self.emit_delimiter(writer)?;

        let cell = field.as_ref();

        if cell.is_empty() {
            self.empty = true;
        }

        if self.inner.should_quote(cell) {
            self.inner.write_quoted_cell(cell, writer)?;
        } else {
            writer.write_all(cell)?;
        }

        self.written += 1;

        Ok(())
    }

    #[inline]
    pub fn write_zero_copy_byte_record<W: Write>(
        &mut self,
        delimiter: u8,
        record: &ZeroCopyByteRecord,
        writer: &mut W,
    ) -> error::Result<()> {
        self.emit_delimiter(writer)?;

        self.written += record.len();

        if self.inner.delimiter == delimiter && record.quote == self.inner.quote {
            let slice = record.as_slice();

            if slice.is_empty() {
                self.empty = true;
            } else {
                writer.write_all(slice)?;
            }
        } else {
            for cell in record.unescaped_iter() {
                if cell.is_empty() {
                    self.empty = true;
                } else {
                    self.write_field(cell, writer)?;
                }
            }
        }

        Ok(())
    }

    #[inline]
    pub fn finalize_record<W: Write>(&mut self, writer: &mut W) -> error::Result<()> {
        if self.written == 1 && self.empty {
            writer.write_all(&[self.inner.quote, self.inner.quote])?;
        }

        writer.write_all(self.inner.line_terminator)?;

        self.written = 0;
        self.empty = false;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Cursor};

    use super::*;

    #[test]
    fn test_write_byte_record() -> io::Result<()> {
        let mut output = Cursor::new(Vec::<u8>::new());
        let serializer = Serializer::default();

        serializer.write_byte_record_no_quoting(&brec!["name", "surname", "age"], &mut output)?;
        serializer.write_byte_record(&brec!["john,", "landis", "45"], &mut output)?;
        serializer.write_byte_record(&brec!["lucy", "get\ngot", "\"te,\"st\""], &mut output)?;

        assert_eq!(
            output.get_ref(),
            b"name,surname,age\n\"john,\",landis,45\nlucy,\"get\ngot\",\"\"\"te,\"\"st\"\"\"\n",
        );

        Ok(())
    }

    #[test]
    fn test_write_empty_cells() {
        fn write(record: &ByteRecord) -> String {
            let mut output = Cursor::new(Vec::<u8>::new());
            let serializer = Serializer::default();
            serializer.write_byte_record(record, &mut output).unwrap();
            String::from_utf8_lossy(output.get_ref()).into_owned()
        }

        assert_eq!(write(&brec![]), "\n");
        assert_eq!(write(&brec![""]), "\"\"\n");
        assert_eq!(write(&brec!["", "", ""]), ",,\n");
        assert_eq!(write(&brec!["name", "", "age"]), "name,,age\n");
        assert_eq!(write(&brec!["name", ""]), "name,\n");
    }

    #[test]
    fn test_should_quote() {
        let serializer = Serializer::default();

        assert_eq!(serializer.should_quote(b"test"), false);
        assert_eq!(serializer.should_quote(b"test,"), true);
        assert_eq!(serializer.should_quote(b"te\"st"), true);
        assert_eq!(serializer.should_quote(b"te\nst"), true);
        assert_eq!(
            serializer.should_quote(b"testtesttesttesttesttesttesttest\n"),
            true
        );
        assert_eq!(serializer.should_quote(b"te\rst"), true);
    }

    #[test]
    fn test_fields_serializer() -> io::Result<()> {
        let mut cursor = Cursor::new(Vec::<u8>::new());
        let serializer = Serializer::default();
        let mut fields_serializer = serializer.fields_serializer();

        fields_serializer.write_field("name", &mut cursor)?;
        fields_serializer.write_field(b"surname", &mut cursor)?;
        fields_serializer.finalize_record(&mut cursor)?;

        assert_eq!(cursor.get_ref(), b"name,surname\n");

        let mut cursor = Cursor::new(Vec::<u8>::new());
        let serializer = Serializer::default();
        let mut fields_serializer = serializer.fields_serializer();

        fields_serializer.write_zero_copy_byte_record(
            b',',
            &ZeroCopyByteRecord::new(b"", &mut vec![], b'"'),
            &mut cursor,
        )?;
        fields_serializer.finalize_record(&mut cursor)?;

        assert_eq!(cursor.get_ref(), b"\"\"\n");

        Ok(())
    }
}
