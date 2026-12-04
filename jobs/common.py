"""Per-record functions called by every engine."""
import base64, io

from PIL import Image, ImageStat

# an eye-openness score below CLOSED_THRESHOLD means closed; alert if over ALERT_RATIO of a window is closed
CLOSED_THRESHOLD = 0.12
ALERT_RATIO = 0.5


def eye_openness(img_b64):
    """Decode a base64 PNG eye image and score how open the eye looks (0 = flat/closed, higher = open)."""
    raw = base64.b64decode(img_b64)
    img = Image.open(io.BytesIO(raw)).convert("L")
    w, h = img.size
    band = img.crop((0, int(h * 0.3), w, int(h * 0.7)))
    return float(ImageStat.Stat(band).stddev[0]) / 255.0


def predict_closed(img_b64):
    """1 if the eye in the image is predicted closed, else 0."""
    return int(eye_openness(img_b64) < CLOSED_THRESHOLD)


def parse_label(raw_label):
    """Parse the text label field into 0 (open) or 1 (closed)."""
    return int(str(raw_label).strip() in ("1", "1.0", "closed"))


# streaming record: kind is image, text, rich (image + label), or probe; ts is the send time in ms
STREAM_FIELDS = [("frame_id", "string"), ("kind", "string"), ("img", "string"), ("label", "string"), ("ts", "bigint")]


def stream_openness(img_b64):
    """Eye-openness score of the image part of a record, or None if the record has no image."""
    return eye_openness(img_b64) if img_b64 else None


def stream_closed(raw_label):
    """Parsed label of the text part of a record, or None if the record has no label."""
    return parse_label(raw_label) if raw_label is not None else None
