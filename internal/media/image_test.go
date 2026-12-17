package media

import (
	"bytes"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"testing"
	"time"
)

func testImage(width, height int) image.Image {
	img := image.NewRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.Set(x, y, color.RGBA{R: uint8(x % 255), G: uint8(y % 255), B: 120, A: 255})
		}
	}
	return img
}

func encodePNG(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, testImage(width, height)); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func encodeJPEG(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, testImage(width, height), &jpeg.Options{Quality: 80}); err != nil {
		t.Fatalf("encode jpeg: %v", err)
	}
	return buf.Bytes()
}

func TestFitDimensions(t *testing.T) {
	cases := []struct {
		w, h, max    int
		wantW, wantH int
	}{
		{400, 200, 256, 256, 128},
		{200, 400, 256, 128, 256},
		{100, 50, 256, 100, 50},
		{256, 256, 256, 256, 256},
		{1, 1000, 256, 1, 256},
	}
	for _, tc := range cases {
		w, h := FitDimensions(tc.w, tc.h, tc.max)
		if w != tc.wantW || h != tc.wantH {
			t.Errorf("FitDimensions(%d,%d,%d) = %d,%d; want %d,%d",
				tc.w, tc.h, tc.max, w, h, tc.wantW, tc.wantH)
		}
	}
}

func TestThumbnailPNGAndJPEG(t *testing.T) {
	pngData, contentType, err := ThumbnailBytes(encodePNG(t, 400, 200))
	if err != nil {
		t.Fatalf("png thumbnail: %v", err)
	}
	if contentType != "image/png" {
		t.Errorf("png content type = %q", contentType)
	}
	img, format, err := image.Decode(bytes.NewReader(pngData))
	if err != nil || format != "png" {
		t.Fatalf("decode png thumbnail format=%q err=%v", format, err)
	}
	if bounds := img.Bounds(); bounds.Dx() != 256 || bounds.Dy() != 128 {
		t.Errorf("png thumbnail bounds = %v, want 256x128", bounds)
	}

	jpgData, contentType, err := ThumbnailBytes(encodeJPEG(t, 200, 400))
	if err != nil {
		t.Fatalf("jpeg thumbnail: %v", err)
	}
	if contentType != "image/jpeg" {
		t.Errorf("jpeg content type = %q", contentType)
	}
	img, format, err = image.Decode(bytes.NewReader(jpgData))
	if err != nil || format != "jpeg" {
		t.Fatalf("decode jpeg thumbnail format=%q err=%v", format, err)
	}
	if bounds := img.Bounds(); bounds.Dx() != 128 || bounds.Dy() != 256 {
		t.Errorf("jpeg thumbnail bounds = %v, want 128x256", bounds)
	}
}

func TestThumbnailBytesInvalidImage(t *testing.T) {
	if _, _, err := ThumbnailBytes([]byte("not an image")); err == nil {
		t.Fatal("expected invalid image error")
	}
}

func TestDerivedThumbnailKey(t *testing.T) {
	key, err := DerivedThumbnailKey("tenant_acme/orders/ord_1/original/01ABC/photo.jpg")
	if err != nil {
		t.Fatalf("DerivedThumbnailKey: %v", err)
	}
	want := "tenant_acme/orders/ord_1/derived/01ABC/photo.jpg"
	if key != want {
		t.Errorf("derived key = %q, want %q", key, want)
	}
	if _, err := DerivedThumbnailKey("tenant_acme/orders/ord_1/photo.jpg"); err == nil {
		t.Fatal("expected error for key without /original/")
	}
}

func TestDefaultConfigAndRetryDelayBounds(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.MaxAttempts != 5 || len(cfg.RetryDelays) != 4 || cfg.Jitter != 0.2 {
		t.Fatalf("default config = %+v", cfg)
	}
	worker := NewWorker(nil, nil, nil, Config{
		MaxAttempts: 3,
		RetryDelays: []time.Duration{100 * time.Millisecond},
		Jitter:      0.2,
	})
	for _, attempt := range []int{1, 2, 3} {
		delay := worker.retryDelay(attempt)
		if delay < 80*time.Millisecond || delay > 120*time.Millisecond {
			t.Errorf("attempt %d delay = %v, want within 80-120ms", attempt, delay)
		}
	}
}
