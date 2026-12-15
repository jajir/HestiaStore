# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `111.546 ms/op` | `89.324 ms/op` | `-19.92%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `55.439 ms/op` | `74.940 ms/op` | `+35.18%` | `better` |
| `diskio-sequential-read-4k:readSequentialFile` | `62.098 ms/op` | `78.392 ms/op` | `+26.24%` | `better` |
| `diskio-sequential-write-1k:writeSequentialFile` | `41.193 ms/op` | `50.942 ms/op` | `+23.67%` | `better` |
| `diskio-sequential-write-32k:writeSequentialFile` | `27.403 ms/op` | `46.031 ms/op` | `+67.98%` | `better` |
| `diskio-sequential-write-4k:writeSequentialFile` | `32.564 ms/op` | `46.532 ms/op` | `+42.90%` | `better` |
