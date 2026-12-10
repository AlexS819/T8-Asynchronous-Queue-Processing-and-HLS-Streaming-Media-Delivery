package model

import (
	"strings"
	"testing"
	"time"
)

func validTask() VideoTask {
	return VideoTask{
		ID:         "6f1c2a3e-0000-4000-8000-000000000001",
		Filename:   "keynote.mp4",
		Resolution: Res720p,
		CreatedAt:  time.Now(),
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*VideoTask)
		wantErr string // підрядок повідомлення; порожній — помилки не чекаємо
	}{
		{"коректне завдання", func(*VideoTask) {}, ""},
		{"порожній id", func(v *VideoTask) { v.ID = "" }, "task id is empty"},
		{"filename з пробілів", func(v *VideoTask) { v.Filename = "   " }, "filename is empty"},
		{"роздільність 4K", func(v *VideoTask) { v.Resolution = "2160p" }, "unsupported resolution"},
		{"порожня роздільність", func(v *VideoTask) { v.Resolution = "" }, "unsupported resolution"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := validTask()
			tt.mutate(&task)

			err := task.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("не очікували помилки, отримали: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("очікували помилку з %q, отримали: %v", tt.wantErr, err)
			}
		})
	}
}

func TestResolutionSupported(t *testing.T) {
	// "1080P" з великою літерою навмисно не проходить: у конвеєрі
	// роздільність порівнюється як точний рядок, інакше довелося б
	// нормалізувати її в кожному місці.
	for _, res := range []string{Res360p, Res480p, Res720p, Res1080p} {
		if !ResolutionSupported(res) {
			t.Errorf("очікували підтримку %q", res)
		}
	}
	for _, res := range []string{"1080P", "4k", "", "720"} {
		if ResolutionSupported(res) {
			t.Errorf("%q не повинна вважатися підтримуваною", res)
		}
	}
}

func TestSupportedResolutionsReturnsCopy(t *testing.T) {
	list := SupportedResolutions()
	list[0] = "broken"

	if !ResolutionSupported(Res360p) {
		t.Fatal("зміна повернутого зрізу не повинна впливати на whitelist")
	}
}
