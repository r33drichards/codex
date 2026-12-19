//! Translate v2 inputs into ordered model content, hook-safe text and public
//! history. WASIX never opens client paths or fetches these media URLs.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use codex_core::TurnInput;
use codex_protocol::models::{
    AudioReference, ContentItem, DEFAULT_IMAGE_DETAIL, ImageDetail, ImageReference, input_text,
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const INVALID: &str = "invalid turn input";
const MEDIA_BYTES: usize = 2 * 1024 * 1024;
const TEXT_BYTES: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
enum Part<'a> {
    Text {
        text: &'a str,
        #[serde(default)]
        text_elements: Vec<TextElement>,
    },
    Image {
        url: Option<&'a str>,
        #[serde(rename = "fileId")]
        file_id: Option<&'a str>,
        detail: Option<ImageDetail>,
    },
    Audio {
        url: Option<&'a str>,
        #[serde(rename = "fileId")]
        file_id: Option<&'a str>,
    },
    Skill {
        name: &'a str,
        path: &'a str,
    },
    Mention {
        name: &'a str,
        path: &'a str,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TextElement {
    byte_range: ByteRange,
    placeholder: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ByteRange {
    start: usize,
    end: usize,
}

pub fn parse(input: &Value) -> Result<TurnInput> {
    let parts = input.as_array().context(INVALID)?;
    ensure!((1..=128).contains(&parts.len()), INVALID);
    let mut content = Vec::with_capacity(parts.len());
    let mut text = Vec::new();
    let mut public = Vec::with_capacity(parts.len());
    let mut media_left = MEDIA_BYTES;
    let mut media_count = 0;
    let mut text_left = TEXT_BYTES;
    for item in parts {
        let part = Part::deserialize(item).map_err(|_| anyhow::anyhow!(INVALID))?;
        match part {
            Part::Text {
                text: value,
                text_elements,
            } => {
                text_left = text_left.checked_sub(value.len()).context(INVALID)?;
                for element in &text_elements {
                    let range = &element.byte_range;
                    ensure!(value.get(range.start..range.end).is_some(), INVALID);
                }
                content.push(input_text(value));
                text.push(value.to_owned());
                public.push(json!({"type":"text","text":value,"text_elements":text_elements}));
            }
            Part::Skill { name, path } | Part::Mention { name, path } => {
                let instructions = crate::extensions::expand(item)?;
                text_left = text_left.checked_sub(instructions.len()).context(INVALID)?;
                content.push(input_text(instructions));
                text.push(format!("${name}"));
                public.push(json!({"type":item["type"],"name":name,"path":path}));
            }
            Part::Image { url, file_id, .. } | Part::Audio { url, file_id } => {
                media_count += 1;
                ensure!(media_count <= 8, INVALID);
                ensure!(
                    item.get("url").is_some() != item.get("fileId").is_some(),
                    INVALID
                );
                match (url, file_id) {
                    (Some(url), None) if url.starts_with("data:") => {
                        check_inline(url, matches!(part, Part::Image { .. }), &mut media_left)?;
                    }
                    (Some(url), None) if matches!(part, Part::Image { .. }) => check_https(url)?,
                    (None, Some(id)) => ensure!(
                        (1..=256).contains(&id.len())
                            && id
                                .bytes()
                                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')),
                        INVALID
                    ),
                    _ => bail!(INVALID),
                }
                content.push(if let Part::Image { detail, .. } = part {
                    let image = match url {
                        Some(url) => ImageReference::Inline {
                            image_url: url.into(),
                        },
                        None => ImageReference::File {
                            file_id: file_id.context(INVALID)?.to_owned(),
                        },
                    };
                    ContentItem::InputImage {
                        image,
                        detail: Some(detail.unwrap_or(DEFAULT_IMAGE_DETAIL)),
                    }
                } else {
                    let audio = match url {
                        Some(url) => AudioReference::Inline {
                            audio_url: url.to_owned(),
                        },
                        None => AudioReference::File {
                            file_id: file_id.context(INVALID)?.to_owned(),
                        },
                    };
                    ContentItem::InputAudio { audio }
                });
                public.push(item.clone());
            }
        }
    }
    ensure!(
        media_count > 0 || text.iter().any(|s| !s.trim().is_empty()),
        INVALID
    );
    Ok(TurnInput {
        content,
        text,
        public,
    })
}

fn check_https(raw: &str) -> Result<()> {
    ensure!(
        raw.len() <= 8192
            && raw.starts_with("https://")
            && !raw.contains(['\\', '#'])
            && !raw.chars().any(|c| c.is_control() || c.is_whitespace()),
        INVALID
    );
    let url = Url::parse(raw).map_err(|_| anyhow::anyhow!(INVALID))?;
    let domain = url.domain().context(INVALID)?;
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.port().is_none()
            && domain.contains('.')
            && !domain.ends_with('.')
            && ![".localhost", ".local", ".internal"]
                .iter()
                .any(|s| domain.ends_with(s)),
        INVALID
    );
    Ok(())
}

// Check the envelope, decoded size and format signature without running
// untrusted media through a decoder. The provider handles full decoding.
pub(crate) fn check_inline(raw: &str, image: bool, remaining: &mut usize) -> Result<()> {
    let (prefix, data) = raw.split_once(',').context(INVALID)?;
    ensure!(data.len() <= remaining.div_ceil(3) * 4, INVALID);
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| anyhow::anyhow!(INVALID))?;
    *remaining = remaining.checked_sub(bytes.len()).context(INVALID)?;
    let valid = match (image, prefix) {
        (true, "data:image/png;base64") => {
            bytes.starts_with(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR") && bytes.len() >= 33
        }
        (true, "data:image/jpeg;base64") => {
            bytes.starts_with(b"\xff\xd8\xff") && bytes.ends_with(b"\xff\xd9")
        }
        (true, "data:image/webp;base64") => {
            bytes.starts_with(b"RIFF") && bytes.get(8..15) == Some(b"WEBPVP8")
        }
        (false, "data:audio/wav;base64") => {
            bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE")
        }
        (false, "data:audio/mpeg;base64" | "data:audio/mp3;base64") => {
            bytes.starts_with(b"ID3") || matches!(&bytes[..], [0xff, b, ..] if b & 0xe0 == 0xe0)
        }
        _ => false,
    };
    ensure!(valid, INVALID);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_stays_out_of_hook_text() -> Result<()> {
        let parts = json!([
            {"type":"image", "url":"https://images.example.org/cat.png"},
            {"type":"text", "text":"épingle", "text_elements":[
                {"byteRange":{"start":0, "end":2}, "placeholder":"é"}
            ]},
            {"type":"audio","fileId":"file-demo"}
        ]);
        let input = parse(&parts)?;
        assert_eq!(input.text, ["épingle"]);
        assert_eq!(json!(input.public), parts);
        assert_eq!(input.content.len(), 3);
        assert!(
            parse(&json!([{"type":"image","fileId":"file-only"}]))?
                .text
                .is_empty()
        );
        assert!(
            parse(&json!([{"type":"text", "text":"é", "text_elements":[
                {"byteRange":{"start":0, "end":1}}
            ]}]))
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn remote_images_require_public_https_names() {
        for raw in [
            "file:///tmp/image.png",
            "https://localhost/image.png",
            "https://example.internal/image.png",
            "https://127.0.0.1/image.png",
            "https://[::1]/image.png",
            "https://a:b@example.org/image.png",
            "https://example.org:4321/image.png",
            "https://example.org/image.png#frag",
        ] {
            assert!(check_https(raw).is_err());
        }
    }

    #[test]
    fn enforces_shared_media_budget_and_signatures() -> Result<()> {
        let mut remaining = 1024;
        for (mime, bytes, image) in [
            ("image/jpeg", b"\xff\xd8\xff\x00\xff\xd9".as_slice(), true),
            ("image/webp", b"RIFF\x08\0\0\0WEBPVP8L", true),
            ("audio/mpeg", b"ID3\x04\0\0\0\0\0\0", false),
        ] {
            let url = format!("data:{mime};base64,{}", STANDARD.encode(bytes));
            let prior = remaining;
            check_inline(&url, image, &mut remaining)?;
            assert_eq!(prior - remaining, bytes.len());
            assert!(check_inline(&url, !image, &mut remaining).is_err());
            assert!(check_inline(&url, image, &mut (bytes.len() - 1)).is_err());
        }
        Ok(())
    }
}
