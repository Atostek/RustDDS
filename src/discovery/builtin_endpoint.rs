use speedy::{Readable, Writable};

#[derive(Debug, PartialEq, Eq, Copy, Clone, Readable, Writable)]
pub struct BuiltinEndpointSet {
  value: u32,
}

impl BuiltinEndpointSet {
  // Note: Names are abbreviated. The common prefix is dropped, because
  // the data type BuiltinEndpointSet provides an enclosing namespace.
  pub const PARTICIPANT_ANNOUNCER: u32 = 0x00000001;
  pub const PARTICIPANT_DETECTOR: u32 = 0x000000002;
  pub const PUBLICATIONS_ANNOUNCER: u32 = 0x00000004;
  pub const PUBLICATIONS_DETECTOR: u32 = 0x00000008;
  pub const SUBSCRIPTIONS_ANNOUNCER: u32 = 0x00000010;
  pub const SUBSCRIPTIONS_DETECTOR: u32 = 0x00000020;

  pub const PARTICIPANT_MESSAGE_DATA_WRITER: u32 = 0x00000400;
  pub const PARTICIPANT_MESSAGE_DATA_READER: u32 = 0x00000800;

  // DDS Security spec v1.1
  // Section 7.4.1.4 Extension to RTPS Standard DCPSParticipants Builtin Topic
  // Table 11
  pub const PUBLICATIONS_SECURE_WRITER: u32 = 1 << 16;
  pub const PUBLICATIONS_SECURE_READER: u32 = 1 << 17;

  pub const SUBSCRIPTIONS_SECURE_WRITER: u32 = 1 << 18;
  pub const SUBSCRIPTIONS_SECURE_READER: u32 = 1 << 19;

  pub const PARTICIPANT_MESSAGE_SECURE_WRITER: u32 = 1 << 20;
  pub const PARTICIPANT_MESSAGE_SECURE_READER: u32 = 1 << 21;

  pub const PARTICIPANT_STATELESS_MESSAGE_WRITER: u32 = 1 << 22;
  pub const PARTICIPANT_STATELESS_MESSAGE_READER: u32 = 1 << 23;

  pub const PARTICIPANT_VOLATILE_MESSAGE_SECURE_WRITER: u32 = 1 << 24;
  pub const PARTICIPANT_VOLATILE_MESSAGE_SECURE_READER: u32 = 1 << 25;

  pub const PARTICIPANT_SECURE_WRITER: u32 = 1 << 26;
  pub const PARTICIPANT_SECURE_READER: u32 = 1 << 27;

  // non-security again
  // RTPS spec v2.5 Section 9.3.2.12
  pub const TOPICS_ANNOUNCER: u32 = 1 << 28;
  pub const TOPICS_DETECTOR: u32 = 1 << 29;

  pub fn from_u32(val: u32) -> Self {
    Self { value: val }
  }

  pub fn contains(&self, other: u32) -> bool {
    (self.value & other) == other
  }
}

#[derive(Debug, PartialEq, Eq, Copy, Clone, Readable, Writable)]
pub struct BuiltinEndpointQos {
  value: u32,
}

impl BuiltinEndpointQos {
  pub const BEST_EFFORT_PARTICIPANT_MESSAGE_DATA_READER: u32 = 0x00000001;

  pub fn is_best_effort(&self) -> bool {
    self.value == Self::BEST_EFFORT_PARTICIPANT_MESSAGE_DATA_READER
  }
}

#[cfg(test)]
mod tests {
  use super::BuiltinEndpointSet;

  // Positions in `bitmask BuiltinEndpointSet_t`, RTPS spec v2.5 Section 9.3.2.12
  #[test]
  fn standard_endpoint_bits_are_at_the_positions_in_the_specification() {
    for (bit, position) in [
      (BuiltinEndpointSet::PARTICIPANT_ANNOUNCER, 0),
      (BuiltinEndpointSet::PARTICIPANT_DETECTOR, 1),
      (BuiltinEndpointSet::PUBLICATIONS_ANNOUNCER, 2),
      (BuiltinEndpointSet::PUBLICATIONS_DETECTOR, 3),
      (BuiltinEndpointSet::SUBSCRIPTIONS_ANNOUNCER, 4),
      (BuiltinEndpointSet::SUBSCRIPTIONS_DETECTOR, 5),
      (BuiltinEndpointSet::PARTICIPANT_MESSAGE_DATA_WRITER, 10),
      (BuiltinEndpointSet::PARTICIPANT_MESSAGE_DATA_READER, 11),
      (BuiltinEndpointSet::TOPICS_ANNOUNCER, 28),
      (BuiltinEndpointSet::TOPICS_DETECTOR, 29),
    ] {
      assert_eq!(bit.trailing_zeros(), position);
      assert_eq!(bit.count_ones(), 1);
    }
  }
}
