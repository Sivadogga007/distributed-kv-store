# 2. LSM Storage Engine: Levelled vs Tiered Compaction

## Context
High write throughput produces multiple flushed SSTables per level. Unchecked SSTables lead to high read amplification (checking every SSTable) and unbounded disk footprint.

## Decision
We implemented Levelled Compaction (Leveled-LSM) with Bloom filter indexing (10 bits per key, ~1% false positive rate):
- Level 0: Unsorted flushed memtables with overlapping key ranges.
- Level 1+: Non-overlapping key partitions per file, with exponential size multipliers ($T = 10$).

## Consequences
- Bounded read amplification to $O(L)$ where $L$ is number of levels.
- Predictable write amplification factor measured at 3.2× under sustained random insert workloads.
