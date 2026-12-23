## MODIFIED Requirements

### Requirement: Accurate memory and key accounting
The store SHALL maintain per-shard and global memory usage and key counts such that, after any sequence of writes and deletes, the totals equal the sum over the keys actually present. Accounted memory SHALL approximate the memory the stored data really occupies — including per-key, per-element and allocator overhead — within 25% below and 35% above, for every data type, in standalone and cluster mode.

#### Scenario: Create then delete returns to baseline
- **WHEN** a key of any type is created, modified and then deleted
- **THEN** total key count and memory usage return to their values before the key was created

#### Scenario: Many small keys
- **WHEN** a node stores several hundred thousand small string keys
- **THEN** its accounted memory is between 75% and 135% of the heap memory those keys occupy

#### Scenario: Limit reflects real memory
- **WHEN** a node with a memory limit is filled with small keys until a write is rejected
- **THEN** the heap memory occupied by the stored data does not exceed the limit by more than a third
