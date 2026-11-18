# Ephemeral MongoDB Bootstrap

Create a temporary development database through Atlas's preview API, wait until it is active, then optionally write and read one synthetic record. The default offline run exercises the same create, polling and data flow using an explicit simulation.

This is useful when an application can be built before its permanent database account exists. The live flow preserves the generated connection credentials locally, keeps them out of logs, and confines example writes to a fresh uniquely named database on the cluster created by that process.

## Run

Requires Python 3.10+. Offline mode needs no packages, account, network or key:

```powershell
python -B bootstrap.py
python -B -m unittest discover -s tests -v
```

To intentionally create a real temporary cloud cluster:

```powershell
python -B bootstrap.py --live --cluster-name MyDevelopmentCluster --state .local/cluster.secret.json
```

For the optional live insert/read check, install the MongoDB driver and use a new state path:

```powershell
python -m pip install -r requirements.txt
python -B bootstrap.py --live --cluster-name MyDataDemo --state .local/data-demo.secret.json --insert-demo
```

Live creation uses MongoDB's cloud API and its terms. It saves the returned URI, claim link and cluster ID before waiting. The state file is created exclusively and never overwritten; keep it private and outside version control. The program requests owner-only file mode on operating systems that enforce it; Windows access follows the folder's existing permissions. The CLI prints neither the password nor the claim token. Open the saved claim URL yourself to retain the cluster. No claim, deletion or production mutation is automated.

## Data flow

```mermaid
flowchart LR
    M{Explicit live flag?} -->|no| F[In-memory Atlas transport]
    M -->|yes| A[Atlas preview create API]
    A --> S[Exclusive private local state]
    F --> P[Bounded active-status polling]
    S --> P
    P --> D[Optional fresh development DB]
    D --> R[Insert one owned record and read it back]
    R --> O[Redacted JSON result]
```

## Code map

| File | Responsibility |
|---|---|
| `bootstrap.py` | Preview HTTP transport, response validation, cluster lifecycle, redacted output, exclusive credential state, owned development-record operation, offline implementations and CLI. |
| `tests/test_bootstrap.py` | API contract, polling deadline/errors, identity matching, write ownership, redaction and exclusive state checks. |
| `requirements.txt` | Optional MongoDB driver; offline execution remains standard library only. |
| `.gitignore` | Excludes credentials, environments, caches and generated artifacts. |

## Limits

The example creates only Atlas Ephemeral clusters. It does not administer an existing cluster or accept an arbitrary connection string for writes. The demo database remains until the temporary cluster expires or you manage it manually. A failed create request is not retried automatically, because an ambiguous network failure could otherwise create duplicate resources. Polling has a deadline; an individual HTTP request also has a bounded timeout.

Tests and the demonstrated run use no live cloud resource or MongoDB server. They establish control flow and request shape, not actual Atlas availability. The public preview API can change. Unclaimed clusters currently pause after two days and are deleted after seven days; claim and expiration details come from the [official create-and-connect tutorial](https://www.mongodb.com/docs/atlas/tutorial/create-ephemeral-cluster/).

See also the open-source [PyMongo driver](https://github.com/mongodb/mongo-python-driver). No upstream code is vendored.
