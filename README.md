# pricing-engine

## Pricing Store invitation access

Engine provisions the Mock Server's invitation reader using its existing database initialization
login. Configure the reader with `INVITE_MOCK_USERNAME` and `INVITE_MOCK_PASSWORD`.
Engine's Flyway grants allow that login to read the `invitations` table in the Pricing Store.
