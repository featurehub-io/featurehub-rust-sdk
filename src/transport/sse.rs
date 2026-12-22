//! Reads server-sent events.

/// One event.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Event {
    pub(crate) name: String,
    pub(crate) data: String,
    /// Its `id:` field, if it has one.
    pub(crate) id: Option<String>,
}

/// Splits a stream of bytes into events.
#[derive(Default)]
pub(crate) struct Parser {
    line: Vec<u8>,
    after_carriage_return: bool,
    started: bool,
    event: Event,
    has_data: bool,
    /// The last `retry:` field, in milliseconds.
    pub(crate) retry: Option<u64>,
}

impl Parser {
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Vec<Event> {
        let mut events = Vec::new();
        for &byte in bytes {
            let line_feed_of_pair = byte == b'\n' && std::mem::take(&mut self.after_carriage_return);
            self.after_carriage_return = byte == b'\r';
            match byte {
                b'\n' if line_feed_of_pair => {}
                b'\r' | b'\n' => {
                    let line = std::mem::take(&mut self.line);
                    events.extend(self.end_line(&line));
                }
                _ => self.line.push(byte),
            }
        }
        events
    }

    fn end_line(&mut self, line: &[u8]) -> Option<Event> {
        let line = String::from_utf8_lossy(line);
        let mut line = line.as_ref();
        if !std::mem::replace(&mut self.started, true) {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
        }
        if line.is_empty() {
            let event = std::mem::take(&mut self.event);
            let has_data = std::mem::take(&mut self.has_data);
            // the standard drops an event without data, but a bye needs none, and an id alone still counts
            return (has_data || !event.name.is_empty() || event.id.is_some()).then_some(event);
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => self.event.name = value.to_owned(),
            "data" => {
                if std::mem::replace(&mut self.has_data, true) {
                    self.event.data.push('\n');
                }
                self.event.data.push_str(value);
            }
            "id" if !value.contains('\0') => self.event.id = Some(value.to_owned()),
            "retry" if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) => {
                self.retry = value.parse().ok();
            }
            _ => {} // a comment, or a field there is no use for
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_are_the_same_however_the_bytes_are_split() {
        let stream = "\u{feff}event: features\r\nid: 1\r\ndata: [\"กรณ์นภัส\"]\r\n\r\n: comment\nretry: 2500\nevent:bye\rdata\r\rdata: a\ndata: b\n\nid: 7\n\nevent: cut";
        let expected = [
            Event {
                name: "features".into(), data: "[\"กรณ์นภัส\"]".into(), id: Some("1".into())
            },
            Event { name: "bye".into(), ..Default::default() },
            Event { data: "a\nb".into(), ..Default::default() },
            Event { id: Some("7".into()), ..Default::default() },
        ];
        for size in 1..stream.len() {
            let mut parser = Parser::default();
            let events: Vec<Event> =
                stream.as_bytes().chunks(size).flat_map(|chunk| parser.push(chunk)).collect();
            assert_eq!(events, expected, "in chunks of {size}");
            assert_eq!(parser.retry, Some(2500));
        }
    }
}
