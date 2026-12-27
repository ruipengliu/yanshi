import unittest

import observe


class ObserveTest(unittest.TestCase):
    def test_aggregate_without_labels_or_samples(self):
        raw = b"""
# HELP go_goroutines synthetic
go_goroutines 118
go_memstats_alloc_bytes_total 2e+09
go_memstats_mallocs_total 1000
go_gc_duration_seconds_count 71
go_gc_duration_seconds_sum 1.4
go_gc_duration_seconds{quantile="1"} 0.3
process_resident_memory_bytes 1.7e+08
yanshi_queue_ready{business_line="private marker",queue="sessions"} 8
yanshi_queue_ready{business_line="other",queue="effects"} 2
yanshi_queue_oldest_wait_seconds{queue="effects"} 0.5
yanshi_queue_oldest_wait_seconds{queue="sessions"} 0.1
yanshi_db_pool_acquires_total 33
unspecified_metric 57
"""
        self.assertEqual(
            observe.selected(raw),
            {
                "go_goroutines": 118,
                "go_memstats_alloc_bytes_total": 2000000000,
                "go_memstats_mallocs_total": 1000,
                "go_gc_duration_seconds_count": 71,
                "go_gc_duration_seconds_sum": 1.4,
                "process_resident_memory_bytes": 170000000,
                "yanshi_queue_ready": 10,
                "yanshi_queue_oldest_wait_seconds": 0.5,
                "yanshi_db_pool_acquires_total": 33,
            },
        )

    def test_invalid_response_is_not_zero(self):
        for data in (b"", b"private marker", b"go_goroutines NaN", b"go_goroutines -Inf"):
            with self.assertRaises(ValueError):
                observe.selected(data)


if __name__ == "__main__":
    unittest.main()
