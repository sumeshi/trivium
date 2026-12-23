//! A wallpaper is a bounded, normalized copy in this application's data directory.
//! No original file path or arbitrary URL is retained in appearance settings.
use std::fs::{self, OpenOptions};
use std::io::{self, Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use image::codecs::{jpeg::JpegDecoder, png::PngDecoder, webp::WebPDecoder};
use image::{DynamicImage, ImageDecoder, ImageEncoder, ImageFormat, Limits};
use serde::Serialize;
use tauri::Manager;
use tauri_plugin_fs::FsExt;
use uuid::Uuid;

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_INPUT_PIXELS: u64 = 32_000_000;
const MAX_DECODE_BYTES: u64 = 128 * 1024 * 1024;
const MAX_INPUT_EDGE: u32 = 32_768;
const MAX_EDGE: u32 = 3_840;
const MAX_PIXELS: u64 = 8_000_000;
const MANAGED_NAME: &str = "wallpaper.bin";

static IMAGE_ADMISSION: OnceLock<tauri::async_runtime::Mutex<()>> = OnceLock::new();

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WallpaperImage {
    pub data_url: String,
    pub width: u32,
    pub height: u32,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum WallpaperImportError {
    Source {
        #[serde(rename = "sourceError")]
        message: String,
    },
    Other(String),
}

impl From<String> for WallpaperImportError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

struct PreparedImage {
    bytes: Vec<u8>,
    mime: &'static str,
    width: u32,
    height: u32,
}

impl PreparedImage {
    fn response(self) -> WallpaperImage {
        WallpaperImage {
            data_url: format!("data:{};base64,{}", self.mime, STANDARD.encode(self.bytes)),
            width: self.width,
            height: self.height,
        }
    }
}

fn managed_path(app: &tauri::AppHandle) -> Result<PathBuf, String> {
    app.path()
        .app_local_data_dir()
        .map(|path| path.join("appearance").join(MANAGED_NAME))
        .map_err(|error| format!("Could not locate appearance storage: {error}"))
}

async fn image_task<T, E, F>(work: F) -> Result<T, E>
where
    T: Send + 'static,
    E: From<String> + Send + 'static,
    F: FnOnce() -> Result<T, E> + Send + 'static,
{
    // Waiters occupy no blocking-pool threads. The worker owns the permit so a
    // dropped IPC future cannot admit another decoder before this one finishes.
    let admission = IMAGE_ADMISSION
        .get_or_init(|| tauri::async_runtime::Mutex::new(()))
        .lock()
        .await;
    tauri::async_runtime::spawn_blocking(move || {
        let _admission = admission;
        work()
    })
    .await
    .map_err(|error| format!("Background image task failed: {error}"))?
}

#[tauri::command]
pub async fn import_wallpaper(
    app: tauri::AppHandle,
    path: String,
) -> Result<WallpaperImage, WallpaperImportError> {
    let destination = managed_path(&app)?;
    let scope = app.fs_scope();
    image_task(move || {
        let source =
            super::bounded_file::authorized_path(Path::new(&path), |path| scope.is_allowed(path))?;
        import_file(&destination, &source)
    })
    .await
}

#[tauri::command]
pub async fn load_wallpaper(app: tauri::AppHandle) -> Result<Option<WallpaperImage>, String> {
    let destination = managed_path(&app)?;
    image_task(move || load_file(&destination)).await
}

#[tauri::command]
pub async fn clear_wallpaper(app: tauri::AppHandle) -> Result<(), String> {
    let destination = managed_path(&app)?;
    image_task(move || clear_file(&destination)).await
}

fn read_bounded(path: &Path) -> Result<Vec<u8>, String> {
    super::bounded_file::read_bounded(path, MAX_BYTES)
}

fn decoder_limits() -> Limits {
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_INPUT_EDGE);
    limits.max_image_height = Some(MAX_INPUT_EDGE);
    limits.max_alloc = Some(MAX_DECODE_BYTES);
    limits
}

fn check_dimensions(width: u32, height: u32, pixels: u64, edge: u32) -> Result<(), String> {
    if width == 0 || height == 0 || width > edge || height > edge {
        return Err(format!(
            "Background image dimensions must be between 1 and {edge} pixels."
        ));
    }
    if u64::from(width) * u64::from(height) > pixels {
        return Err(format!(
            "Background image exceeds the {} million pixel limit.",
            pixels / 1_000_000
        ));
    }
    Ok(())
}

fn decode<D: ImageDecoder>(mut decoder: D, pixels: u64, edge: u32) -> Result<DynamicImage, String> {
    let (width, height) = decoder.dimensions();
    // Check the header and output allocation before constructing a pixel buffer.
    check_dimensions(width, height, pixels, edge)?;
    if decoder.total_bytes() > MAX_DECODE_BYTES {
        return Err("Background image needs too much decoded memory.".into());
    }
    decoder
        .set_limits(decoder_limits())
        .map_err(|error| format!("Background image exceeds decoding limits: {error}"))?;
    let orientation = decoder
        .orientation()
        .unwrap_or(image::metadata::Orientation::NoTransforms);
    let mut image = DynamicImage::from_decoder(decoder)
        .map_err(|error| format!("Could not decode background image: {error}"))?;
    image.apply_orientation(orientation);
    Ok(image)
}

fn validate_webp_container(bytes: &[u8], pixels: u64, edge: u32) -> Result<(), String> {
    let invalid = || "Background WebP contains a truncated or invalid RIFF chunk.".to_string();
    if bytes.len() < 12 || &bytes[..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return Err(invalid());
    }
    let declared = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if declared.checked_add(8) != Some(bytes.len()) {
        return Err(invalid());
    }
    let mut position = 12usize;
    let mut canvas = None;
    let mut frame = None;
    let animated =
        || "Animated WebP backgrounds are not supported. Choose a static image.".to_string();
    while position < bytes.len() {
        let header_end = position.checked_add(8).ok_or_else(invalid)?;
        if header_end > bytes.len() {
            return Err(invalid());
        }
        let length =
            u32::from_le_bytes(bytes[position + 4..header_end].try_into().unwrap()) as usize;
        let payload_end = header_end.checked_add(length).ok_or_else(invalid)?;
        let padded_end = payload_end.checked_add(length & 1).ok_or_else(invalid)?;
        if padded_end > bytes.len() {
            return Err(invalid());
        }
        let payload = &bytes[header_end..payload_end];
        let dimensions = match &bytes[position..position + 4] {
            b"VP8X" => {
                if payload.len() != 10 {
                    return Err(invalid());
                }
                if payload[0] & 2 != 0 {
                    return Err(animated());
                }
                let width = u32::from_le_bytes([payload[4], payload[5], payload[6], 0]) + 1;
                let height = u32::from_le_bytes([payload[7], payload[8], payload[9], 0]) + 1;
                canvas = Some((width, height));
                Some((width, height))
            }
            b"VP8 " => {
                if payload.len() < 10 || payload[0] & 1 != 0 || payload[3..6] != [0x9d, 1, 0x2a] {
                    return Err(invalid());
                }
                let width = u32::from(u16::from_le_bytes([payload[6], payload[7]]) & 0x3fff);
                let height = u32::from(u16::from_le_bytes([payload[8], payload[9]]) & 0x3fff);
                frame = Some((width, height));
                Some((width, height))
            }
            b"VP8L" => {
                if payload.len() < 5 || payload[0] != 0x2f {
                    return Err(invalid());
                }
                let header = u32::from_le_bytes(payload[1..5].try_into().unwrap());
                let dimensions = ((header & 0x3fff) + 1, ((header >> 14) & 0x3fff) + 1);
                frame = Some(dimensions);
                Some(dimensions)
            }
            // The codec inspects ANMF subchunks even without the animation
            // flag. Reject animation containers before their nested metadata
            // can bypass these top-level bounds and static-frame checks.
            b"ANIM" | b"ANMF" => return Err(animated()),
            _ => None,
        };
        if let Some((width, height)) = dimensions {
            check_dimensions(width, height, pixels, edge)?;
        }
        if let (Some(canvas), Some(frame)) = (canvas, frame) {
            if canvas != frame {
                return Err("Background WebP frame dimensions do not match its canvas.".into());
            }
        }
        position = padded_end;
    }
    Ok(())
}

fn decode_static(bytes: &[u8], pixels: u64, edge: u32) -> Result<DynamicImage, String> {
    let format = image::guess_format(bytes)
        .map_err(|_| "Choose a PNG, JPEG or WebP image file.".to_string())?;
    let error = |error| format!("Could not inspect background image: {error}");
    match format {
        ImageFormat::Png => {
            let decoder =
                PngDecoder::with_limits(Cursor::new(bytes), decoder_limits()).map_err(error)?;
            if decoder.is_apng().map_err(error)? {
                return Err(
                    "Animated PNG backgrounds are not supported. Choose a static image.".into(),
                );
            }
            decode(decoder, pixels, edge)
        }
        ImageFormat::Jpeg => decode(
            JpegDecoder::new(Cursor::new(bytes)).map_err(error)?,
            pixels,
            edge,
        ),
        ImageFormat::WebP => {
            // The WebP decoder allocates metadata using declared RIFF lengths.
            // Validate every chunk against the bounded source before it can read
            // EXIF orientation; its generic ImageDecoder limits do not cover it.
            // VP8X canvas dimensions can differ from the embedded VP8 header.
            // Check both before the codec allocates its internal frame buffers.
            validate_webp_container(bytes, pixels, edge)?;
            let decoder = WebPDecoder::new(Cursor::new(bytes)).map_err(error)?;
            if decoder.has_animation() {
                return Err(
                    "Animated WebP backgrounds are not supported. Choose a static image.".into(),
                );
            }
            decode(decoder, pixels, edge)
        }
        _ => Err("Choose a PNG, JPEG or WebP image file.".into()),
    }
}

fn target_dimensions(width: u32, height: u32) -> (u32, u32) {
    let edge_scale = f64::from(MAX_EDGE) / f64::from(width.max(height));
    let pixel_scale = (MAX_PIXELS as f64 / (f64::from(width) * f64::from(height))).sqrt();
    let scale = 1.0_f64.min(edge_scale).min(pixel_scale);
    (
        (f64::from(width) * scale).floor().max(1.0) as u32,
        (f64::from(height) * scale).floor().max(1.0) as u32,
    )
}

#[derive(Default)]
struct BoundedBuffer {
    bytes: Vec<u8>,
    full: bool,
}
impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_BYTES.saturating_sub(self.bytes.len()) {
            self.full = true;
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "Encoded background image is too large",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn prepare(bytes: &[u8]) -> Result<PreparedImage, String> {
    if bytes.len() > MAX_BYTES {
        return Err("Background image must be 16 MiB or smaller.".into());
    }
    let mut image = decode_static(bytes, MAX_INPUT_PIXELS, MAX_INPUT_EDGE)?;
    let (width, height) = target_dimensions(image.width(), image.height());
    if (width, height) != (image.width(), image.height()) {
        image = image.resize_exact(width, height, image::imageops::FilterType::Triangle);
    }
    loop {
        let mut output = BoundedBuffer::default();
        let has_alpha = image.color().has_alpha();
        let result = if has_alpha {
            let pixels = image.to_rgba8();
            image::codecs::png::PngEncoder::new_with_quality(
                &mut output,
                image::codecs::png::CompressionType::Fast,
                image::codecs::png::FilterType::Adaptive,
            )
            .write_image(
                pixels.as_raw(),
                pixels.width(),
                pixels.height(),
                image::ExtendedColorType::Rgba8,
            )
        } else {
            let pixels = image.to_rgb8();
            image::codecs::jpeg::JpegEncoder::new_with_quality(&mut output, 90).write_image(
                pixels.as_raw(),
                pixels.width(),
                pixels.height(),
                image::ExtendedColorType::Rgb8,
            )
        };
        match result {
            Ok(()) => {
                return Ok(PreparedImage {
                    bytes: output.bytes,
                    mime: if has_alpha { "image/png" } else { "image/jpeg" },
                    width: image.width(),
                    height: image.height(),
                })
            }
            Err(_) if output.full && (image.width() > 1 || image.height() > 1) => {
                // Unusually noisy alpha images can exceed the encoded budget.
                // Downsample once more instead of retaining a huge data URL.
                image = image.resize_exact(
                    (image.width() / 2).max(1),
                    (image.height() / 2).max(1),
                    image::imageops::FilterType::Triangle,
                );
            }
            Err(error) => return Err(format!("Could not encode background image: {error}")),
        }
    }
}

fn validate_managed_directory(destination: &Path) -> Result<bool, String> {
    let directory = destination
        .parent()
        .ok_or("Invalid background storage directory.")?;
    match fs::symlink_metadata(directory) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err("Background storage must be a regular application directory.".into());
            }
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("Could not inspect background storage: {error}")),
    }
}

fn ensure_managed_directory(destination: &Path) -> Result<(), String> {
    if validate_managed_directory(destination)? {
        return Ok(());
    }
    let directory = destination
        .parent()
        .ok_or("Invalid background storage directory.")?;
    trivium_engine::store::ensure_ordinary_directory(directory).map_err(|error| {
        if error.kind() == io::ErrorKind::InvalidInput {
            "Background storage must be a regular application directory.".into()
        } else {
            format!("Could not create background storage: {error}")
        }
    })
}

fn import_file(destination: &Path, source: &Path) -> Result<WallpaperImage, WallpaperImportError> {
    let prepared = read_bounded(source)
        .and_then(|bytes| prepare(&bytes))
        .map_err(|message| WallpaperImportError::Source { message })?;
    ensure_managed_directory(destination)?;
    let temporary = destination.with_file_name(format!(".wallpaper-{}.tmp", Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        file.write_all(&prepared.bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, destination)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary);
        return Err(format!("Could not save the background copy: {error}").into());
    }
    Ok(prepared.response())
}

fn load_file(destination: &Path) -> Result<Option<WallpaperImage>, String> {
    if !validate_managed_directory(destination)? {
        return Ok(None);
    }
    match fs::symlink_metadata(destination) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("Could not inspect the background copy: {error}")),
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err("The background copy must be a regular application file.".into());
        }
        Ok(_) => {}
    }
    let bytes = read_bounded(destination)?;
    let image = decode_static(&bytes, MAX_PIXELS, MAX_EDGE)?;
    let mime = match image::guess_format(&bytes) {
        Ok(ImageFormat::Png) => "image/png",
        Ok(ImageFormat::Jpeg) => "image/jpeg",
        _ => return Err("The background copy is not a normalized image. Choose it again.".into()),
    };
    Ok(Some(
        PreparedImage {
            bytes,
            mime,
            width: image.width(),
            height: image.height(),
        }
        .response(),
    ))
}

fn clear_file(destination: &Path) -> Result<(), String> {
    if !validate_managed_directory(destination)? {
        return Ok(());
    }
    match fs::remove_file(destination) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("Could not remove the background copy: {error}")),
    }
}

#[cfg(test)]
mod tests;
