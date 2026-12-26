use amqp_serde::types::{AmqpChannelId, ShortUint};

const INITIAL_BIT_MASK: u64 = 1u64 << 63;

pub(crate) struct ChannelIdRepository {
    /// Each bit represents two states: 1: occupied, 0: free.
    /// Real id is calculated by word position in Vec + bit position in word (from MSB).
    id_state: Vec<u64>,
    /// Lower bound on the first word index that may still contain a free (0) bit.
    /// Invariant: every word at index < next_free_word equals u64::MAX.
    next_free_word: usize,
}
impl ChannelIdRepository {
    pub fn new(channel_max: ShortUint) -> Self {
        let len = match channel_max {
            0 => 1 + (u16::MAX as usize - 1) / 64,
            max => 1 + (max as usize - 1) / 64,
        };

        Self {
            id_state: vec![0; len],
            next_free_word: 0,
        }
    }

    fn is_free(&self, pos: usize, mask: u64) -> bool {
        (mask & self.id_state[pos]) == 0
    }

    fn set_occupied(&mut self, pos: usize, mask: u64) {
        self.id_state[pos] |= mask;
    }

    fn set_free(&mut self, pos: usize, mask: u64) {
        self.id_state[pos] &= !mask;
    }

    fn get_pos_mask(&self, id: AmqpChannelId) -> (usize, u64) {
        let idx = (id - 1) as usize;
        let pos = idx >> 6;
        let mask = INITIAL_BIT_MASK >> (idx & 63);
        (pos, mask)
    }

    pub fn allocate(&mut self) -> AmqpChannelId {
        let rel = self.id_state[self.next_free_word..]
            .iter()
            .position(|&w| w != u64::MAX)
            .expect("id allocation never fail");
        let pos = self.next_free_word + rel;
        let word = self.id_state[pos];
        let bit = word.leading_ones() as usize;
        let updated = word | (INITIAL_BIT_MASK >> bit);
        self.id_state[pos] = updated;
        self.next_free_word = if updated == u64::MAX { pos + 1 } else { pos };
        (pos * 64 + bit + 1) as AmqpChannelId
    }
    /// true: OK, false: already released
    pub fn release(&mut self, id: AmqpChannelId) -> bool {
        assert_ne!(0, id, "connection's default channel 0 cannot be released");

        let (pos, mask) = self.get_pos_mask(id);
        if self.is_free(pos, mask) {
            // already released
            false
        } else {
            self.set_free(pos, mask);
            if pos < self.next_free_word {
                self.next_free_word = pos;
            }
            true
        }
    }

    /// true: OK, false: already reserved
    pub fn reserve(&mut self, id: AmqpChannelId) -> bool {
        assert_ne!(0, id, "connection's default channel 0 cannot be reserved");
        let (pos, mask) = self.get_pos_mask(id);

        if !self.is_free(pos, mask) {
            // already occupied
            false
        } else {
            self.set_occupied(pos, mask);
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::ChannelIdRepository;

    #[test]
    fn test_id_allocate_and_release() {
        let channel_max = 2047;
        let mut id_repo = ChannelIdRepository::new(channel_max);

        let mut ids = HashSet::new();
        // allocate to max
        for _ in 0..channel_max {
            let id = id_repo.allocate();
            // id should be unique
            assert_eq!(true, ids.insert(id));
        }
        // free all
        for id in ids {
            assert_eq!(true, id_repo.release(id));
        }
        //can allocte to max again
        let mut ids = HashSet::new();

        for _ in 0..channel_max {
            let id = id_repo.allocate();
            // id should be unique
            assert_eq!(true, ids.insert(id));
        }
    }

    #[test]
    fn test_id_reserve_and_release() {
        let channel_max = 2047;
        let mut id_repo = ChannelIdRepository::new(channel_max);

        let mut ids = vec![];
        // reserver all id: from '1' to max
        for i in 1..channel_max + 1 {
            assert_eq!(true, id_repo.reserve(i));
            ids.push(i);
        }
        // free all
        for id in ids {
            assert_eq!(true, id_repo.release(id));
        }
        // can allocte to max again
        for _ in 0..channel_max {
            id_repo.allocate();
        }
    }

    #[test]
    fn test_cannot_reserve_occupied_id() {
        let channel_max = 2047;
        let mut id_repo = ChannelIdRepository::new(channel_max);

        let mut ids = HashSet::new();
        // allocate to max
        for _ in 0..channel_max {
            let id = id_repo.allocate();
            // id should be unique
            assert_eq!(true, ids.insert(id));
        }
        // failed to reserve
        for id in ids {
            assert_eq!(false, id_repo.reserve(id));
        }
    }

    #[test]
    fn test_id_allocate_and_release_with_channel_max_zero() {
        let channel_max = 0;
        let mut id_repo = ChannelIdRepository::new(channel_max);

        let mut ids = HashSet::new();
        // allocate to max
        for _ in 0..u16::MAX {
            let id = id_repo.allocate();
            // id should be unique
            assert_eq!(true, ids.insert(id));
        }
        // free all
        for id in ids {
            assert_eq!(true, id_repo.release(id));
        }
        //can allocte to max again
        let mut ids = HashSet::new();

        for _ in 0..u16::MAX {
            let id = id_repo.allocate();
            // id should be unique
            assert_eq!(true, ids.insert(id));
        }
    }

    #[test]
    fn test_lowest_free_id_across_word_boundaries() {
        let mut repo = ChannelIdRepository::new(256);
        for expected in 1..=130 {
            assert_eq!(repo.allocate(), expected);
        }
        // Release across multiple 64-bit word boundaries out of order.
        assert!(repo.release(129));
        assert!(repo.release(65));
        assert!(repo.release(64));
        assert!(repo.release(1));
        assert!(!repo.release(64));

        // Allocations must reclaim the lowest free ids in ascending order.
        assert_eq!(repo.allocate(), 1);
        assert_eq!(repo.allocate(), 64);
        assert_eq!(repo.allocate(), 65);
        assert_eq!(repo.allocate(), 129);
        assert_eq!(repo.allocate(), 131);

        // Interleave reserve ahead of next_free_word and ensure allocate skips it.
        assert!(repo.reserve(132));
        assert!(!repo.reserve(132));
        assert_eq!(repo.allocate(), 133);
    }
}
