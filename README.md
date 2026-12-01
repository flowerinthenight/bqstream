[![main](https://github.com/flowerinthenight/bqstream/actions/workflows/main.yml/badge.svg)](https://github.com/flowerinthenight/bqstream/actions/workflows/main.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/flowerinthenight/bqstream.svg)](https://pkg.go.dev/github.com/flowerinthenight/bqstream)

**NOTE: BigQuery recommends using its [Storage Write API](https://cloud.google.com/bigquery/docs/write-api) instead of its legacy streaming API which this library uses.**

## bqstream

A simple wrapper library for streaming data to BigQuery. By default, it will create streaming goroutines equal to the number of cores it's running on.

## Authentication

The library uses [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials), so no credentials are passed in code. ADC looks for credentials in this order:

1. The `GOOGLE_APPLICATION_CREDENTIALS` environment variable, pointing to a credentials file (service account key, workload identity federation config, etc.):
   ```
   GOOGLE_APPLICATION_CREDENTIALS=/path/to/credentials.json
   ```
2. Your local user credentials, set up with:
   ```
   gcloud auth application-default login
   ```
3. The attached service account when running on Google Cloud (GKE Workload Identity, Cloud Run, GCE, etc.).

The identity needs permission to insert rows into the target table, for example the `roles/bigquery.dataEditor` role on the dataset.

## Usage

To use the library, you can do something like this:

```go
// The data that we will be streaming to BigQuery.
type Data struct {
	Key   string
	Value string
}

// Save implements the ValueSaver interface.
func (d *Data) Save() (map[string]bigquery.Value, string, error) {
	return map[string]bigquery.Value{
		"key":   d.Key,
		"value": d.Value,
	}, "", nil
}

// Create a streamer for a table in Tokyo region.
streamer := bqstream.New("project01", "asia-northeast1", "dataset01", "table01")

// Start the streaming goroutines. Add() is a no-op until Start() succeeds.
err := streamer.Start(context.Background())
if err != nil {
	log.Fatal(err)
}

// Close stops intake, waits for all queued data to be written, then closes
// the BigQuery client. Call it before exiting so queued data isn't lost.
defer streamer.Close()

// Stream the data.
streamer.Add([]*Data{
	{
		Key:   "samplekey",
		Value: "samplevalue",
	},
})
```
