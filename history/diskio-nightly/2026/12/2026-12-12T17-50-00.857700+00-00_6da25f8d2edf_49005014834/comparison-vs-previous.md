# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `67.542 ms/op` | `86.460 ms/op` | `+28.01%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `54.788 ms/op` | `55.197 ms/op` | `+0.75%` | `neutral` |
| `diskio-sequential-read-4k:readSequentialFile` | `56.747 ms/op` | `63.588 ms/op` | `+12.06%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `31.068 ms/op` | `39.772 ms/op` | `+28.02%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `42.470 ms/op` | `27.283 ms/op` | `-35.76%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `33.815 ms/op` | `31.841 ms/op` | `-5.84%` | `warning` |
