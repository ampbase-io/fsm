package fixture

import (
	"os"
	"syscall"
	"testing"
	"time"
)

const wrong = "the answer is wrong"

// TestMain ends the process in a way of its own, once the tests are over, when the answer is 43.
func TestMain(m *testing.M) {
	code := m.Run()
	if Answer() == 43 {
		os.Exit(3)
	}
	os.Exit(code)
}

// The tests below pass while the answer is right. When it is not each says so, or something near to it, and most
// do something else as well.

func TestSays(t *testing.T) {
	if Answer() != 42 {
		t.Error(wrong)
	}
}

func TestSaysAnother(t *testing.T) {
	if Answer() != 42 {
		t.Error("the set-up failed")
	}
}

func TestLogs(t *testing.T) {
	if Answer() != 42 {
		t.Log(wrong)
		t.Error("the set-up failed")
	}
}

func TestSiblings(t *testing.T) {
	t.Run("intended", func(*testing.T) {})
	t.Run("other", func(t *testing.T) {
		if Answer() != 42 {
			t.Error(wrong)
		}
	})
}

func TestSkips(t *testing.T) {
	if Answer() != 42 {
		t.Skip(wrong)
	}
}

func TestPanics(t *testing.T) {
	if Answer() != 42 {
		t.Error(wrong)
		panic("at the disco")
	}
}

// TestPanicsLater has a subtest that is over and has said what it should by the time of the panic.
func TestPanicsLater(t *testing.T) {
	t.Run("intended", func(t *testing.T) {
		if Answer() != 42 {
			t.Error(wrong)
		}
	})
	if Answer() != 42 {
		go func() { panic("in the background") }()
		time.Sleep(time.Hour)
	}
}

func TestExits(t *testing.T) {
	t.Run("intended", func(t *testing.T) {
		if Answer() != 42 {
			t.Error(wrong)
		}
	})
	if Answer() != 42 {
		os.Exit(1)
	}
}

func TestIsKilled(t *testing.T) {
	t.Run("intended", func(t *testing.T) {
		if Answer() != 42 {
			t.Error(wrong)
		}
	})
	if Answer() != 42 {
		syscall.Kill(os.Getpid(), syscall.SIGKILL)
		time.Sleep(time.Hour)
	}
}

func TestHangs(t *testing.T) {
	t.Run("intended", func(t *testing.T) {
		if Answer() != 42 {
			t.Error(wrong)
		}
	})
	if Answer() != 42 {
		time.Sleep(time.Hour)
	}
}

// TestIsUnsound fails whatever the answer is.
func TestIsUnsound(t *testing.T) { t.Error(wrong) }
