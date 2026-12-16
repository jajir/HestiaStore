# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `89.324 ms/op` | `82.806 ms/op` | `-7.30%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `74.940 ms/op` | `57.207 ms/op` | `-23.66%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `78.392 ms/op` | `64.283 ms/op` | `-18.00%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `50.942 ms/op` | `39.862 ms/op` | `-21.75%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `46.031 ms/op` | `27.198 ms/op` | `-40.91%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `46.532 ms/op` | `32.244 ms/op` | `-30.71%` | `worse` |
