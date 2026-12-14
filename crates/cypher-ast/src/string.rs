/// Decodes the digits after `u` or `U`, consuming input only on success.
pub fn decode_unicode_escape<I: Iterator<Item = char> + Clone>(escape: char, characters: &mut I) -> Result<char, UnicodeEscapeError> {
    const UTF16_HEX_DIGITS: usize = 4;
    let width = match escape {
        'u' => UTF16_HEX_DIGITS,
        'U' => UTF16_HEX_DIGITS * 2,
        _ => return Err(UnicodeEscapeError::InvalidDigits),
    };
    let mut remaining = characters.clone();
    let code = hex_digits(&mut remaining, width)?;
    let decoded = if escape == 'u' && (0xD800..=0xDBFF).contains(&code) {
        if remaining.next() != Some('\\') || remaining.next() != Some('u') {
            return Err(UnicodeEscapeError::InvalidScalar);
        }
        let low = hex_digits(&mut remaining, UTF16_HEX_DIGITS)?;
        char::decode_utf16([code as u16, low as u16])
            .next()
            .ok_or(UnicodeEscapeError::InvalidScalar)?
            .map_err(|_| UnicodeEscapeError::InvalidScalar)?
    } else {
        char::from_u32(code).ok_or(UnicodeEscapeError::InvalidScalar)?
    };
    *characters = remaining;
    Ok(decoded)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnicodeEscapeError {
    InvalidDigits,
    InvalidScalar,
}

fn hex_digits(characters: &mut impl Iterator<Item = char>, width: usize) -> Result<u32, UnicodeEscapeError> {
    (0..width).try_fold(0, |value, _| {
        let digit = characters
            .next()
            .and_then(|character| character.to_digit(16))
            .ok_or(UnicodeEscapeError::InvalidDigits)?;
        Ok((value << 4) | digit)
    })
}
