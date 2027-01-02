# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `77.784 ms/op` | `77.221 ms/op` | `-0.72%` | `neutral` |
| `diskio-sequential-read-32k:readSequentialFile` | `50.193 ms/op` | `49.009 ms/op` | `-2.36%` | `neutral` |
| `diskio-sequential-read-4k:readSequentialFile` | `56.898 ms/op` | `56.609 ms/op` | `-0.51%` | `neutral` |
| `diskio-sequential-write-1k:writeSequentialFile` | `36.627 ms/op` | `42.559 ms/op` | `+16.20%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `35.498 ms/op` | `55.692 ms/op` | `+56.89%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `34.144 ms/op` | `40.657 ms/op` | `+19.08%` | `better` |
