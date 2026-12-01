# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `82.896 ms/op` | `79.120 ms/op` | `-4.56%` | `warning` |
| `diskio-sequential-read-32k:readSequentialFile` | `55.653 ms/op` | `50.241 ms/op` | `-9.73%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `61.521 ms/op` | `54.950 ms/op` | `-10.68%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `39.728 ms/op` | `37.702 ms/op` | `-5.10%` | `warning` |
| `diskio-sequential-write-32k:writeSequentialFile` | `26.827 ms/op` | `51.859 ms/op` | `+93.31%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `31.116 ms/op` | `38.227 ms/op` | `+22.85%` | `better` |
