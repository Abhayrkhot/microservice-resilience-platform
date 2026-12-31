import pytest

from shop.topology import GATEWAY, PAGES, SERVICES, callers, dependencies, timeout_s


def test_twenty_services_all_in_use() -> None:
    assert len(SERVICES) == 20
    assert {name for name in SERVICES if not callers(name)} == {GATEWAY}
    for name in SERVICES:
        assert dependencies(name) <= SERVICES.keys()


def test_page_shares_add_up() -> None:
    assert sum(page.share for page in PAGES.values()) == pytest.approx(1)


def test_parents_outlast_one_timed_out_child() -> None:
    for name in SERVICES:
        for child in dependencies(name):
            assert timeout_s(name) > timeout_s(child) + 0.1
