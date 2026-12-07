//go:build js && wasm

package main

import (
	"syscall/js"

	"github.com/loom-go/signals"
)

func main() {
	doc := js.Global().Get("document")

	count := signals.NewSignal(0)

	signals.Effect(func(_ signals.CleanupRegisterFn) {
		doc.Call("getElementById", "count").Set("textContent", count.Get())
	})

	doc.Call("getElementById", "btn").Call("addEventListener", "click",
		js.FuncOf(func(this js.Value, args []js.Value) any {
			count.Set(count.Get() + 1)
			return nil
		}))

	<-make(chan struct{})
}
