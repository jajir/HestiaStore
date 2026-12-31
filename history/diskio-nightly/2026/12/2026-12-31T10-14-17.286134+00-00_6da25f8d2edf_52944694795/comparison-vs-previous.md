# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `78.955 ms/op` | `64.755 ms/op` | `-17.98%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `51.317 ms/op` | `54.517 ms/op` | `+6.24%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `55.501 ms/op` | `60.034 ms/op` | `+8.17%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `42.807 ms/op` | `30.821 ms/op` | `-28.00%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `31.352 ms/op` | `45.196 ms/op` | `+44.15%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `38.811 ms/op` | `33.726 ms/op` | `-13.10%` | `worse` |
