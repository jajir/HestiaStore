# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `77.493 ms/op` | `99.577 ms/op` | `+28.50%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `48.915 ms/op` | `62.390 ms/op` | `+27.55%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `55.675 ms/op` | `68.770 ms/op` | `+23.52%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `44.078 ms/op` | `43.485 ms/op` | `-1.34%` | `neutral` |
| `diskio-sequential-write-32k:writeSequentialFile` | `64.527 ms/op` | `27.215 ms/op` | `-57.82%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `41.170 ms/op` | `33.390 ms/op` | `-18.90%` | `worse` |
