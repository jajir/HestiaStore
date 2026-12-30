# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `94.361 ms/op` | `78.955 ms/op` | `-16.33%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `78.471 ms/op` | `51.317 ms/op` | `-34.60%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `76.681 ms/op` | `55.501 ms/op` | `-27.62%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `48.632 ms/op` | `42.807 ms/op` | `-11.98%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `41.285 ms/op` | `31.352 ms/op` | `-24.06%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `45.976 ms/op` | `38.811 ms/op` | `-15.58%` | `worse` |
