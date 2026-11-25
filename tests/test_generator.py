
from lakehouse.generator import generate


def test_generator_is_reproducible_for_same_seed(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"

    first_manifest = generate(first, n_customers=40, n_accounts=60, n_txns=100, seed=17)
    second_manifest = generate(second, n_customers=40, n_accounts=60, n_txns=100, seed=17)

    assert first_manifest == second_manifest
    first_files = sorted(path.name for path in first.iterdir())
    second_files = sorted(path.name for path in second.iterdir())
    assert first_files == second_files
    for filename in first_files:
        assert (first / filename).read_bytes() == (second / filename).read_bytes()


def test_generator_changes_output_for_different_seed(tmp_path):
    first = tmp_path / "seed-one"
    second = tmp_path / "seed-two"

    generate(first, n_customers=40, n_accounts=60, n_txns=100, seed=1)
    generate(second, n_customers=40, n_accounts=60, n_txns=100, seed=2)

    assert (first / "customers.csv").read_bytes() != (second / "customers.csv").read_bytes()
