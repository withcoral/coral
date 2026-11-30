// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! XML that Coral writes. quick-xml escapes each attribute value and text,
//! and closes each element it opens.

use quick_xml::Writer;

/// The XML that `write` writes, as text.
///
/// # Panics
/// Only if `write` returns an I/O error, which writing to memory never
/// raises, or if quick-xml wrote text that is not UTF-8, which it does not
/// with the `&str` values it is given.
pub(crate) fn write(write: impl FnOnce(&mut Writer<Vec<u8>>) -> std::io::Result<()>) -> String {
    let mut writer = Writer::new(Vec::new());
    write(&mut writer).expect("writing to memory does not fail");
    String::from_utf8(writer.into_inner()).expect("quick-xml writes the UTF-8 it is given")
}
