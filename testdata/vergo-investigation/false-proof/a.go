package unsound

type tray struct{ cups []int }

func GrownThenSet(n int, xs []int) int {
	t := tray{cups: []int{1}}
	out := append(t.cups, xs...)
	t.cups[0] = n
	return out[0]
}
