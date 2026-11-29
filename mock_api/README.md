# Mock USGS API

Start the fixture server from the repository root with `python -m mock_api`.
It listens on `127.0.0.1:8000` by default. Set `USGS_BASE_URL` to
`http://127.0.0.1:8000` when running the pipeline locally. In a container, start
the server with `--host 0.0.0.0` and use `http://mock-api:8000` as the base URL.

`/query` returns GeoJSON and applies `starttime`, `endtime`, `updatedafter`,
`orderby=time-asc`, `limit`, and the one-based `offset`. `/count` reports the
number of matches before pagination. It returns plain text by default, or JSON
with `format=geojson`. Omitting the time bounds searches the full fixture.
The valid fixture contains events from January 1 through January 5, 2025. The
revised fixture updates two of those events on January 7 and 8.

Switch behaviors with a JSON `POST` to `/control`. Omitted options keep their current values.

```sh
curl -X POST http://127.0.0.1:8000/control \
  -H 'Content-Type: application/json' \
  -d '{"rate_limit": 2}'
```

| JSON option | Behavior |
| --- | --- |
| `{"rate_limit": 2}` | The next two `/query` or `/count` requests return 429 with `Retry-After: 1`. |
| `{"fail": true}` | Return 500 until set to `false`. |
| `{"delay_seconds": 2}` | Delay successful responses by two seconds. Use `0` to clear the delay. |
| `{"dataset": "malformed"}` | Serve fixture records that exercise R001 through R011. |
| `{"dataset": "mixed"}` | Serve the three valid events and one event with an invalid latitude. |
| `{"dataset": "revised"}` | Serve revised events with the same event IDs as the valid fixture. |

Restore the initial behavior with
`{"dataset":"valid","rate_limit":0,"fail":false,"delay_seconds":0}`.
