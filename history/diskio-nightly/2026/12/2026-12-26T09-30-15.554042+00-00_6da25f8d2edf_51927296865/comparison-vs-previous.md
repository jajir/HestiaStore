# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `67.390 ms/op` | `85.903 ms/op` | `+27.47%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `61.152 ms/op` | `56.203 ms/op` | `-8.09%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `57.149 ms/op` | `63.496 ms/op` | `+11.11%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `30.553 ms/op` | `39.277 ms/op` | `+28.55%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `36.789 ms/op` | `26.881 ms/op` | `-26.93%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `35.146 ms/op` | `31.994 ms/op` | `-8.97%` | `worse` |
