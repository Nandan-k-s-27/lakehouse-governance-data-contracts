# How we handle personal data

*One page, for everyone. No technical knowledge needed.*

**What we hold and why.** We hold customers' names, contact details, birth dates and addresses, their orders,
what they agreed to, and the messages they send to support. We use them to deliver orders, answer questions and
stop fraud. We do not use data that partners send us for marketing. We never ask for or store Aadhaar numbers in
our customer records; automated scrubbing still redacts any Aadhaar-like number someone types into a support
message as defense in depth.

**The four levels.**

| Level | Meaning | Example |
|---|---|---|
| Public | Safe to publish | List of cities we serve |
| Internal | Staff only | Number of orders per day |
| Confidential | Needs a business reason | What one customer spent |
| Restricted | Personal data | Email, phone, birth date |

**Who can see personal data, and who approves it.** By default, nobody. South analysts (`south_analysts`) see
only the South region, with names, addresses, birth dates and raw support messages (`body`) hidden, emails reduced
to the last 4 characters, and phone numbers reduced to the last 2 digits; any group without an explicit region
policy sees no rows. Fraud investigators see unmasked Silver and Gold tables across every region (not landing,
Bronze, quarantine or governance tables), because they must contact people. The data protection owner approves
each new investigator and reviews the list every three months.

**How long we keep it.**

| Data | Kept for |
|---|---|
| Files as they arrive | 30 days |
| Records we could not accept | 30 days |
| Untouched copies of what we received | 400 days |
| Support messages | 2 years |
| Customers, orders and agreements | As long as someone is a customer, or until they ask us to delete them |

If a court or regulator tells us to keep something, routine deletion stops until they release it. Table history
metadata (without personal values) is kept for 30 days (`delta.logRetentionDuration`), and weekly retention
cleanup can trail the 30-day and 400-day cutoffs above by up to 7 days.

**How a person asks for deletion.** They write to support, who open a request. We delete their data from every
place we keep it. Hidden older copies expire seven days later, and we then check that nothing is left. We aim to
finish within two weeks, and the limit is 90 days. We keep the request number, the customer number and a record
of what was deleted, so that we can show it was done. Before we delete the account of someone who has simply been
inactive, we tell them 48 hours ahead.

**What happens after a mistake.** Tell the data protection owner the same day, even if you are not sure. We can
list who opened which data. The Board must get a detailed report within 72 hours.

**Who owns this page.** The data protection owner (`privacy@example.com`). Next review: 1 June 2027.

*This page belongs to a learning project and is not legal advice.*
