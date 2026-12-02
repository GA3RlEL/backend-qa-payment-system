import pytest

@pytest.mark.parametrize("amount", [149.99, 500, 999.99])
def test_payment_amount(amount):
    
    assert amount > 0
    assert amount < 1000