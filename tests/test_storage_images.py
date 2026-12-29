import builtins
import subprocess
import sys

import pytest
from PIL import Image

from persistence_kit.storage import StorageConfigError, reduce_image
from image_samples import (
    BLUE,
    ORIENTATION_TAG,
    RED,
    animated,
    clear_png,
    encoded,
    noise,
    opened,
    palette_png,
    srgb_profile,
    turned_jpeg,
    two_halves,
)


def is_close(found, expected, margin=12):
    return all(abs(one - other) <= margin for one, other in zip(found, expected, strict=True))


@pytest.mark.parametrize("data", [clear_png(), palette_png()], ids=["rgba", "palette"])
def test_a_png_gets_smaller_as_webp_and_keeps_its_transparency(data):
    reduced = opened(reduce_image(data, "image/png", 320))

    assert (reduced.format, reduced.size, reduced.mode) == ("WEBP", (320, 160), "RGBA")
    assert reduced.getpixel((20, 80))[3] == 0
    assert reduced.getpixel((300, 80))[3] == 255


@pytest.mark.parametrize("orientation", range(1, 9))
@pytest.mark.parametrize("progressive", [False, True])
def test_a_turned_jpeg_comes_out_upright_with_the_width_that_is_seen(orientation, progressive):
    from PIL import ImageOps

    data = turned_jpeg(orientation, progressive=progressive)
    seen = ImageOps.exif_transpose(opened(data))
    expected = (200, round(200 * seen.height / seen.width))

    reduced = opened(reduce_image(data, "image/jpeg", 200))

    assert reduced.size == expected
    assert ORIENTATION_TAG not in reduced.getexif()
    for place in ((0.1, 0.1), (0.9, 0.1), (0.1, 0.9), (0.9, 0.9)):
        here = reduced.getpixel((int(place[0] * reduced.width), int(place[1] * reduced.height)))
        there = seen.getpixel((int(place[0] * seen.width), int(place[1] * seen.height)))
        assert is_close(here, there)


def test_an_image_narrower_than_the_width_is_never_enlarged():
    reduced = opened(reduce_image(clear_png((200, 100)), "image/png", 320))

    assert (reduced.format, reduced.size) == ("WEBP", (200, 100))


def test_a_webp_is_reduced_and_one_already_narrow_is_left_alone():
    data = encoded(two_halves((800, 400)), "WEBP")

    assert opened(reduce_image(data, "image/webp", 320)).size == (320, 160)
    assert reduce_image(data, "image/webp", 800) is None


def test_the_color_profile_stays_and_the_metadata_does_not():
    profile = srgb_profile()
    data = encoded(two_halves((800, 400)), "PNG", icc_profile=profile, exif=Image.Exif())

    reduced = opened(reduce_image(data, "image/png", 320))

    assert reduced.info["icc_profile"] == profile
    assert "exif" not in reduced.info


def test_a_gray_image_keeps_its_look():
    data = encoded(Image.new("L", (800, 400), 90), "PNG")

    assert is_close(opened(reduce_image(data, "image/png", 320)).getpixel((5, 5)), (90, 90, 90), 3)


def test_the_colors_stay_in_their_place():
    reduced = opened(reduce_image(encoded(two_halves((800, 400)), "PNG"), "image/png", 320))

    assert is_close(reduced.getpixel((20, 80)), RED)
    assert is_close(reduced.getpixel((300, 80)), BLUE)


def test_a_phone_photo_with_a_second_picture_inside_is_reduced():
    second = two_halves((80, 40))
    data = encoded(two_halves((800, 400)), "MPO", save_all=True, append_images=[second])

    assert opened(reduce_image(data, "image/jpeg", 320)).size == (320, 160)


@pytest.mark.parametrize(
    ("data", "content_type"),
    [
        (b'<svg xmlns="http://www.w3.org/2000/svg"/>', "image/svg+xml"),
        (animated("GIF"), "image/gif"),
        (animated("PNG"), "image/png"),
        (animated("WEBP"), "image/webp"),
        (b"not an image", "image/png"),
        (b"", "image/jpeg"),
        (encoded(noise((800, 400)), "PNG")[:4000], "image/png"),
        (encoded(noise((800, 400)), "JPEG")[:4000], "image/jpeg"),
        (clear_png(), "image/jpeg"),
        (encoded(Image.new("CMYK", (800, 400)), "JPEG"), "image/jpeg"),
        (encoded(Image.new("L", (10, 20000)), "PNG"), "image/png"),
        (clear_png(), None),
    ],
    ids=[
        "svg",
        "gif",
        "animated-png",
        "animated-webp",
        "text",
        "empty",
        "cut-png",
        "cut-jpeg",
        "another-type",
        "cmyk",
        "too-tall-for-webp",
        "no-type",
    ],
)
def test_what_cannot_be_reduced_gives_nothing(data, content_type):
    assert reduce_image(data, content_type, 320) is None


def test_an_image_with_too_many_pixels_is_not_decoded():
    data = clear_png((800, 400))

    assert reduce_image(data, "image/png", 320, max_pixels=800 * 400 - 1) is None
    assert reduce_image(data, "image/png", 320, max_decoded_pixels=800 * 400 - 1) is None


def test_a_transparent_image_counts_twice():
    limit = 800 * 400

    assert reduce_image(clear_png(), "image/png", 320, max_decoded_pixels=limit) is None
    assert reduce_image(clear_png(), "image/png", 320, max_decoded_pixels=limit * 2)
    assert reduce_image(
        encoded(two_halves((800, 400)), "PNG"), "image/png", 320, max_decoded_pixels=limit
    )


def test_a_large_jpeg_passes_when_it_is_decoded_smaller_and_a_progressive_one_does_not():
    image = two_halves((1600, 800))
    limit = 400 * 200

    assert reduce_image(encoded(image, "JPEG"), "image/jpeg", 200, max_decoded_pixels=limit)
    assert reduce_image(encoded(image, "JPEG"), "image/jpeg", 800, max_decoded_pixels=limit) is None
    assert (
        reduce_image(
            encoded(image, "JPEG", progressive=True), "image/jpeg", 200, max_decoded_pixels=limit
        )
        is None
    )


def test_a_width_below_one_is_an_error():
    with pytest.raises(ValueError):
        reduce_image(clear_png(), "image/png", 0)


def test_without_pillow_the_message_names_the_extra(monkeypatch):
    real_import = builtins.__import__

    def without_pillow(name, *args, **kwargs):
        if name == "PIL":
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_pillow)

    with pytest.raises(StorageConfigError, match=r"persistence-kit\[images\]"):
        reduce_image(clear_png(), "image/png", 320)


def test_pillow_is_not_loaded_until_an_image_is_reduced():
    code = (
        "import sys; "
        "from persistence_kit.storage import read_image_copy, reduce_image, serve_image_copy; "
        "print('PIL' in sys.modules)"
    )

    result = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)

    assert result.stdout.strip() == "False"
