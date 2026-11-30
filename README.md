# Distributed Mailbox

CS 415 Assignment 2, Group 2. This Python 3.13 service sends mail to a user's home site. Each site stores its mail on two storage nodes and keeps a copy of another site's mail.

| Site | Front end |
| --- | --- |
| leilt | `10.100.2.3:8000` |
| eyosias | `10.100.2.18:8000` |
| anane | `10.100.2.17:8000` |
| robel | `10.100.2.8:8000` |

## Start a site

Put the same four files (`frontend.py`, `storage.py`, `local_replication.py`, and `site_replication.py`) in a folder. Use a separate terminal or tmux window for each process. On **both node-2 and node-3**, run the storage command for your site. Then, on **node-1**, run its front end command.

Run these commands from the folder containing the four Python files. Replace `SITE` with `leilt`, `eyosias`, `anane`, or `robel`.

| node-2 and node-3 | node-1 |
| --- | --- |
| `python3.13 storage.py --local-home SITE --data-dir data` | `python3.13 frontend.py --site SITE` |

Storage listens on port 8001; the front end listens on port 8000. Mail is saved in each storage node's `data` folder. Keep the same site list and addresses in `frontend.py` on all four sites.

## To check if it works

From your site's node-1, run these commands. Replace `robel` with your own site name in the first two:

```sh
curl -i --max-time 3 http://node-2:8001/internal/snapshot/robel
curl -i --max-time 3 http://node-3:8001/internal/snapshot/robel
curl -sS --max-time 3 http://localhost:8000/status
```

`/status` should show all four sites and both local storage nodes as `true` when everyone is running.

To try sending and reading mail from Robel's node-1:

```sh
curl -i --max-time 3 -X POST http://localhost:8000/mail \
  -H 'Content-Type: application/json' \
  -d '{"from":"tester","to":"user0","subject":"hello","body":"test message"}'
curl -i --max-time 3 http://localhost:8000/mailbox/user0
```

Clients can also read one message, change its `read` flag, and delete it.