# data-target-assets

A Pennsieve workflow data target that creates a viewer asset from the files a
processor wrote. It is the implementation of the `Pennsieve Package Asset`
target type. It runs as an ECS task or an AWS Lambda function.

The repository builds two binaries. `cmd/asset` is described here.
`cmd/timeseries` is a separate target with its own image.

## How it works

1. Reads the properties file named by `ASSET_PROPERTIES_FILE` from `INPUT_DIR`.
2. Picks the upload root: `INPUT_DIR`, or the directory named by `root_path` in
   the properties file.
3. Resolves the package IDs of the run (see below).
4. Creates the asset with `POST {apiHost2}/packages/assets?dataset_id=...`. The
   response holds temporary S3 credentials for the asset prefix.
5. Uploads every file under the upload root, 16 files at a time, in 64 MB
   parts. It renews the credentials before they expire.
6. Sets the asset status to `ready` with `PATCH /packages/assets/{assetId}`.
7. Reports `assetId` as a run output. A failure here is logged and does not
   fail the run.

Every call sends the header
`Authorization: Callback workflow-service:{executionRunId}:{callbackToken}`.

## Package IDs

The target links the asset to the source packages of the run. The viewers and
the Pennsieve Agent find an asset by asking for the assets of one package, so
an asset with no links is invisible to them.

The target reads `dataSources` from `GET /compute/workflows/runs/{runId}`:

- A source with `packageIds` contributes them as listed.
- A source with `kind: "viewVersion"` lists no packages. The target reads the
  entries of the view version from
  `GET /views/runs/{runId}/{viewId}/versions/{version}/entries` and keeps the
  `packageId` of each entry whose `datasetId` equals `DATASET_ID`.

The run fails when a view version yields no package of the target dataset, and
when the run yields no package at all. A run with `CHAT_SESSION_ID` set
resolves the packages the same way, then creates the asset with no links.

## Configuration

Required environment variables:

| Variable | Description |
|----------|-------------|
| `INPUT_DIR` | Directory that holds the files to upload |
| `CALLBACK_TOKEN` | Callback token of the run |
| `EXECUTION_RUN_ID` | Workflow execution run ID |
| `DATASET_ID` | Dataset that receives the asset |
| `PENNSIEVE_API_HOST2` | Base URL of the Pennsieve API, for example `https://api2.pennsieve.net` |
| `ASSET_TYPE` | Asset type, for example `timeseries-zarr` |
| `ASSET_NAME` | Display name of the asset |
| `ASSET_PROPERTIES_FILE` | JSON file in `INPUT_DIR` with the asset properties |

Optional environment variables:

| Variable | Description |
|----------|-------------|
| `ORGANIZATION_ID` | Organization ID, for logging |
| `CHAT_SESSION_ID` | Links the asset to a chat session and skips the package links |

### Asset properties

The properties file holds one JSON object. Its keys become the `properties` of
the asset, except `root_path`.

`root_path` names a directory, relative to `INPUT_DIR`, whose contents become
the asset. The target consumes the key and does not store it. Use it when the
processor writes one directory, such as a Zarr bundle, so that `zarr.json`
lands at the top of the asset prefix. The path must name an existing directory
that holds files inside `INPUT_DIR`. An absolute path, a path that leaves
`INPUT_DIR`, or a missing or empty directory fails the run. Without the key,
the target uploads every file in `INPUT_DIR` except the properties file.

```json
{ "root_path": "session.zarr", "sample_rate": 512 }
```

This file uploads `session.zarr/zarr.json` as `zarr.json` and stores
`{"sample_rate": 512}` on the asset.

### Lambda mode

When `AWS_LAMBDA_RUNTIME_API` is set, the handler takes a JSON event. It sets
the matching environment variables, then sets each key of `params` as an
environment variable.

```json
{
  "inputDir": "/mnt/efs/input",
  "executionRunId": "...",
  "callbackToken": "...",
  "datasetId": "...",
  "organizationId": "...",
  "targetType": "Pennsieve Package Asset",
  "params": {
    "ASSET_TYPE": "timeseries-zarr",
    "ASSET_NAME": "assets",
    "ASSET_PROPERTIES_FILE": "asset-properties.json",
    "PENNSIEVE_API_HOST2": "https://api2.pennsieve.net"
  }
}
```

## Build and test

```bash
make build-asset         # build the binary into bin/
make test                # run the tests
make docker-build-asset  # build the Docker image
make docker-push-asset   # build and push the Docker image
```

Run `make help` for every target.
