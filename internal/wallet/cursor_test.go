package wallet

import "testing"

func FuzzDecodeCursor(f *testing.F) {
	f.Add("")
	f.Add(encodeCursor(1))
	f.Add(encodeCursor(1_234_567))

	f.Fuzz(func(t *testing.T, cursor string) {
		id, err := decodeCursor(cursor)
		if err != nil || cursor == "" {
			return // refused, or the first page
		}
		if id <= 0 || encodeCursor(id) != cursor {
			t.Errorf("decodeCursor(%q) = %d, but we'd write %d as %q", cursor, id, id, encodeCursor(id))
		}
	})
}
