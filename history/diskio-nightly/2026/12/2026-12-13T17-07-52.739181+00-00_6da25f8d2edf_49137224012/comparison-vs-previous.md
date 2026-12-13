# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `86.460 ms/op` | `111.546 ms/op` | `+29.01%` | `better` |
| `diskio-sequential-read-32k:readSequentialFile` | `55.197 ms/op` | `55.439 ms/op` | `+0.44%` | `neutral` |
| `diskio-sequential-read-4k:readSequentialFile` | `63.588 ms/op` | `62.098 ms/op` | `-2.34%` | `neutral` |
| `diskio-sequential-write-1k:writeSequentialFile` | `39.772 ms/op` | `41.193 ms/op` | `+3.57%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `27.283 ms/op` | `27.403 ms/op` | `+0.44%` | `neutral` |
| `diskio-sequential-write-4k:writeSequentialFile` | `31.841 ms/op` | `32.564 ms/op` | `+2.27%` | `neutral` |
