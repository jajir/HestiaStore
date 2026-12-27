# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `85.903 ms/op` | `77.493 ms/op` | `-9.79%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `56.203 ms/op` | `48.915 ms/op` | `-12.97%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `63.496 ms/op` | `55.675 ms/op` | `-12.32%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `39.277 ms/op` | `44.078 ms/op` | `+12.22%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `26.881 ms/op` | `64.527 ms/op` | `+140.05%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `31.994 ms/op` | `41.170 ms/op` | `+28.68%` | `better` |
