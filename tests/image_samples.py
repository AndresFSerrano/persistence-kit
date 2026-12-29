from io import BytesIO

from PIL import Image, ImageCms

RED = (200, 16, 46)
BLUE = (20, 60, 200)
ORIENTATION_TAG = 0x0112


def encoded(image: Image.Image, image_format: str, **options) -> bytes:
    out = BytesIO()
    image.save(out, image_format, **options)
    return out.getvalue()


def opened(data: bytes) -> Image.Image:
    image = Image.open(BytesIO(data))
    image.load()
    return image


def noise(size: tuple[int, int]) -> Image.Image:
    return Image.effect_noise((size[0] // 4 + 1, size[1] // 4 + 1), 60).resize(size).convert("RGB")


def clear_png(size: tuple[int, int] = (800, 400)) -> bytes:
    image = Image.new("RGBA", size, (*RED, 0))
    image.paste((*RED, 255), (size[0] // 2, 0, size[0], size[1]))
    return encoded(image, "PNG")


def palette_png(size: tuple[int, int] = (800, 400)) -> bytes:
    image = Image.new("P", size, 0)
    image.putpalette([*RED, *BLUE])
    image.paste(1, (size[0] // 2, 0, size[0], size[1]))
    return encoded(image, "PNG", transparency=0)


def two_halves(size: tuple[int, int]) -> Image.Image:
    image = Image.new("RGB", size, RED)
    image.paste(BLUE, (size[0] // 2, 0, size[0], size[1]))
    return image


def turned_jpeg(orientation: int, size: tuple[int, int] = (800, 400), **options) -> bytes:
    exif = Image.Exif()
    exif[ORIENTATION_TAG] = orientation
    return encoded(two_halves(size), "JPEG", exif=exif, quality=90, **options)


def animated(image_format: str) -> bytes:
    frames = [Image.new("RGB", (800, 400), color) for color in (RED, BLUE)]
    return encoded(frames[0], image_format, save_all=True, append_images=frames[1:], duration=100)


def srgb_profile() -> bytes:
    return ImageCms.ImageCmsProfile(ImageCms.createProfile("sRGB")).tobytes()
