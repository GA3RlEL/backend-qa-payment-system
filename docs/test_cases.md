# PAY-001 — Payment API Test Cases

| ID | Scenario | Test Data | Expected Result |
| --- | --- | --- | --- |
| TC01 | Create valid payment | order_id=1, amount=150 | HTTP 201, status PENDING, record exists in DB |
| TC02 | Create with invalid order_id | order_id=0, amount =1 | HTTP 422, status N/A, No payment record created |
| TC03 | Create with invalid amount (too small) | order_id=5, amount =0 | HTTP 422, status N/A, No payment record created |
| TC04 | Create with valid amount (top BVA) | order_id=1, amount =999.99 | HTTP 201, status PENDING, record exists in DB |
| TC05 | Create with invalid amount (too big) | order_id=1, amount =1000 | HTTP 422, status N/A, No payment record created |
| TC06 | Create with already exist order_id | precondition: already existed payment with order=1, order_id=1, amount=1 | HTTP 409, status N/A, existing payment record remains unchanged, No additional payment record created. |
| TC07 | Create with invalid amount (wrong type) | order_id=1, amount="amount" | HTTP 422, status N/A, No payment record created |
| TC08 | Create with invalid order_id (wrong type) | order_id="order", amount=1 | HTTP 422, status N/A, No payment record created |
| TC09 | Create with invalid order_id (missing parameter) | amount=1 | HTTP 422, status N/A, No payment record created |
| TC10 | Create with invalid amount (missing parameter) | order_id=1 | HTTP 422, status N/A, No payment record created |
| TC11 | Create with invalid amount (negative value) | order_id=1, amount=-50 | HTTP 422, status N/A, No payment record created |
| TC12 | Create with invalid order_id (negative value) | order_id=-1, amount=50 | HTTP 422, status N/A, No payment record created |

### Test Environment and Data Management

- Each test case must be independent of other test cases.
- Ensure that the required database state is established before test execution.
- Remove relevant test data or use unique order IDs to avoid conflicts.
- Prepare any existing payment records required by the test case preconditions.
- Remove test data after execution where applicable.
