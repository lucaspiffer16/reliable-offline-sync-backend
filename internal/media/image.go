package media

import (
	"bytes"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"strings"

	"golang.org/x/image/draw"
)

// ThumbnailMaxDimension is the longest side of generated thumbnails in pixels.
const ThumbnailMaxDimension = 256

// ErrInvalidImage marks undecodable or unsupported image bytes.
var ErrInvalidImage = errors.New("invalid image")

// DecodeImage decodes a JPEG or PNG image, returning its format name.
func DecodeImage(data []byte) (image.Image, string, error) {
	img, format, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrInvalidImage, err)
	}
	if format != "jpeg" && format != "png" {
		return nil, "", fmt.Errorf("%w: unsupported format %q", ErrInvalidImage, format)
	}
	return img, format, nil
}

// EncodeThumbnail scales src so its longest side is at most 256 pixels while
// preserving aspect ratio and encodes it in the source format.
func EncodeThumbnail(src image.Image, format string) ([]byte, string, error) {
	bounds := src.Bounds()
	width, height := bounds.Dx(), bounds.Dy()
	if width <= 0 || height <= 0 {
		return nil, "", ErrInvalidImage
	}
	dstW, dstH := FitDimensions(width, height, ThumbnailMaxDimension)
	dst := image.NewNRGBA(image.Rect(0, 0, dstW, dstH))
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, bounds, draw.Over, nil)

	var buf bytes.Buffer
	switch format {
	case "jpeg":
		if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 85}); err != nil {
			return nil, "", fmt.Errorf("encode jpeg thumbnail: %w", err)
		}
		return buf.Bytes(), "image/jpeg", nil
	case "png":
		if err := png.Encode(&buf, dst); err != nil {
			return nil, "", fmt.Errorf("encode png thumbnail: %w", err)
		}
		return buf.Bytes(), "image/png", nil
	default:
		return nil, "", fmt.Errorf("%w: unsupported format %q", ErrInvalidImage, format)
	}
}

// ThumbnailBytes decodes image bytes and returns the encoded thumbnail plus its
// content type.
func ThumbnailBytes(data []byte) ([]byte, string, error) {
	img, format, err := DecodeImage(data)
	if err != nil {
		return nil, "", err
	}
	return EncodeThumbnail(img, format)
}

// FitDimensions scales width/height down so the longest side is at most max
// and preserves aspect ratio. Images already within bounds are unchanged.
func FitDimensions(width, height, max int) (int, int) {
	if max <= 0 || (width <= max && height <= max) {
		return width, height
	}
	if width >= height {
		scaled := int((int64(height)*int64(max) + int64(width)/2) / int64(width))
		if scaled < 1 {
			scaled = 1
		}
		return max, scaled
	}
	scaled := int((int64(width)*int64(max) + int64(height)/2) / int64(height))
	if scaled < 1 {
		scaled = 1
	}
	return scaled, max
}

// DerivedThumbnailKey maps an immutable original key
// tenant_x/orders/{uid}/original/{upload_id}/name to the deterministic derived
// key tenant_x/orders/{uid}/derived/{upload_id}/name.
func DerivedThumbnailKey(fileKey string) (string, error) {
	const marker = "/original/"
	idx := strings.LastIndex(fileKey, marker)
	if idx < 0 || idx+len(marker) >= len(fileKey) {
		return "", fmt.Errorf("%w: %q", ErrInvalidImage, fileKey)
	}
	return fileKey[:idx] + "/derived/" + fileKey[idx+len(marker):], nil
}
