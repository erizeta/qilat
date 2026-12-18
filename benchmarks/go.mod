module github.com/erizeta/qilat/benchmarks

go 1.26.0

require (
	github.com/quic-go/quic-go v0.66.0
	github.com/valyala/fasthttp v1.83.0
)

require (
	github.com/quic-go/qpack v0.6.0 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)

require (
	github.com/erizeta/qilat v0.0.0-00010101000000-000000000000
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/molecule-man/go-brrr v1.3.2-0.20261101111244-7f3bd1ff320b // indirect
	github.com/valyala/bytebufferpool v1.0.0 // indirect
)

replace github.com/erizeta/qilat => ../
