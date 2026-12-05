# Benchmark Comparison

- Profile: `diskio-nightly`
- Baseline SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Candidate SHA: `6da25f8d2edfcb35fc090cb0bcf177026066b7a3`
- Thresholds: neutral `<= 3.0%`, fail `> 7.0%` regression

| Metric | Baseline | Candidate | Delta | Status |
| --- | ---: | ---: | ---: | --- |
| `diskio-sequential-read-1k:readSequentialFile` | `87.260 ms/op` | `67.028 ms/op` | `-23.19%` | `worse` |
| `diskio-sequential-read-32k:readSequentialFile` | `72.929 ms/op` | `56.713 ms/op` | `-22.23%` | `worse` |
| `diskio-sequential-read-4k:readSequentialFile` | `77.613 ms/op` | `60.574 ms/op` | `-21.95%` | `worse` |
| `diskio-sequential-write-1k:writeSequentialFile` | `51.836 ms/op` | `31.268 ms/op` | `-39.68%` | `worse` |
| `diskio-sequential-write-32k:writeSequentialFile` | `52.533 ms/op` | `40.562 ms/op` | `-22.79%` | `worse` |
| `diskio-sequential-write-4k:writeSequentialFile` | `43.892 ms/op` | `33.933 ms/op` | `-22.69%` | `worse` |
