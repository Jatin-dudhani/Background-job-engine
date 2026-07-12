from job_engine.backoff import compute_backoff


def test_backoff_increases_with_attempts():
    b1 = compute_backoff(1, base_delay=10, max_delay=3600, jitter=False)
    b2 = compute_backoff(2, base_delay=10, max_delay=3600, jitter=False)
    b3 = compute_backoff(3, base_delay=10, max_delay=3600, jitter=False)
    assert b1 == 10
    assert b2 == 20
    assert b3 == 40


def test_backoff_capped_at_max():
    b = compute_backoff(10, base_delay=10, max_delay=100, jitter=False)
    assert b == 100


def test_backoff_with_jitter():
    results = {compute_backoff(2, base_delay=10, max_delay=3600, jitter=True) for _ in range(100)}
    assert any(r != 20 for r in results)
    assert all(10 <= r <= 30 for r in results)
