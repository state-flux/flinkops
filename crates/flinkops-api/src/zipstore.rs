//! 极简 ZIP 打包（STORED，不压缩）。
//!
//! 诊断包要一次给出 CRD / 事件 / 异常 / 指标 / 日志 / 审计，打包成 zip 最直观。
//! 为一个诊断功能引入 `zip` + `flate2` 两个依赖不值得——这些都是文本，
//! 用 STORED（不压缩）写出来的包任何解压工具都认，几十 KB 的差异换零依赖。
//!
//! 格式：`[local header + data] × n` + `[central directory]` + `[EOCD]`。
//! 只写最小字段集（不写 extra、不做 zip64）——诊断包不会到 4GB。
pub struct ZipBuilder {
    entries: Vec<(String, Vec<u8>)>,
}

impl Default for ZipBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ZipBuilder {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// 加一个文件。`name` 用 `/` 分隔（解压后是目录结构）。
    ///
    /// **条目名会被清洗**：诊断包的 `name` 来自查询参数，若原样写进 zip，
    /// 拿到包的人用普通 unzip 解压就会写到目标目录之外（zip-slip）。
    /// 这里统一把 `..`、反斜杠、控制字符、绝对路径、空段替换掉。
    pub fn add(&mut self, name: &str, data: impl Into<Vec<u8>>) {
        self.entries.push((sanitize_entry(name), data.into()));
    }

    /// 加一个 JSON 文件（自动 pretty 打印，方便人直接看）。
    pub fn add_json(&mut self, name: &str, v: &serde_json::Value) {
        let text = serde_json::to_string_pretty(v).unwrap_or_else(|_| "{}".into());
        self.add(name, text.into_bytes());
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn finish(self) -> Vec<u8> {
        let mut out = Vec::new();
        let mut central: Vec<u8> = Vec::new();
        let mut offset: u32 = 0;

        for (name, data) in &self.entries {
            let crc = crc32(data);
            let name_len = name.len() as u16;
            let size = data.len() as u32;

            // ---- local file header
            out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
            out.extend_from_slice(&10u16.to_le_bytes()); // version needed
            out.extend_from_slice(&0u16.to_le_bytes()); // flags
            out.extend_from_slice(&0u16.to_le_bytes()); // method: 0 = stored
            out.extend_from_slice(&0u16.to_le_bytes()); // mod time
            out.extend_from_slice(&0u16.to_le_bytes()); // mod date
            out.extend_from_slice(&crc.to_le_bytes());
            out.extend_from_slice(&size.to_le_bytes()); // compressed
            out.extend_from_slice(&size.to_le_bytes()); // uncompressed
            out.extend_from_slice(&name_len.to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes()); // extra len
            out.extend_from_slice(name.as_bytes());
            out.extend_from_slice(data);

            // ---- central directory record
            central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
            central.extend_from_slice(&10u16.to_le_bytes()); // version made by
            central.extend_from_slice(&10u16.to_le_bytes()); // version needed
            central.extend_from_slice(&0u16.to_le_bytes());
            central.extend_from_slice(&0u16.to_le_bytes());
            central.extend_from_slice(&0u16.to_le_bytes());
            central.extend_from_slice(&0u16.to_le_bytes());
            central.extend_from_slice(&crc.to_le_bytes());
            central.extend_from_slice(&size.to_le_bytes());
            central.extend_from_slice(&size.to_le_bytes());
            central.extend_from_slice(&name_len.to_le_bytes());
            central.extend_from_slice(&0u16.to_le_bytes()); // extra
            central.extend_from_slice(&0u16.to_le_bytes()); // comment
            central.extend_from_slice(&0u16.to_le_bytes()); // disk start
            central.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
            central.extend_from_slice(&0u32.to_le_bytes()); // external attrs
            central.extend_from_slice(&offset.to_le_bytes());
            central.extend_from_slice(name.as_bytes());

            offset = out.len() as u32;
        }

        let central_offset = out.len() as u32;
        let central_size = central.len() as u32;
        out.extend_from_slice(&central);
        // ---- end of central directory
        out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // disk
        out.extend_from_slice(&0u16.to_le_bytes()); // disk with cd
        out.extend_from_slice(&(self.entries.len() as u16).to_le_bytes());
        out.extend_from_slice(&(self.entries.len() as u16).to_le_bytes());
        out.extend_from_slice(&central_size.to_le_bytes());
        out.extend_from_slice(&central_offset.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // comment len
        out
    }
}

/// CRC-32（IEEE 802.3，zip 用的那个）。表驱动太长，位运算版本足够。
fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for b in data {
        crc ^= *b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// 清洗 zip 条目名：禁止穿越与危险字符。
///
/// 规则：按 `/` 分段 → 丢掉空段、`.`、`..` → 每段只保留 `[A-Za-z0-9._-]`
/// （其余替换成 `_`）→ 重新拼回。清洗后一定落在包内。
fn sanitize_entry(name: &str) -> String {
    let cleaned: Vec<String> = name
        .split(['/', '\\'])
        .filter(|seg| !seg.is_empty() && *seg != "." && *seg != "..")
        .map(|seg| {
            seg.chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                        c
                    } else {
                        '_'
                    }
                })
                .collect::<String>()
        })
        .filter(|seg| !seg.is_empty())
        .collect();
    if cleaned.is_empty() {
        "unnamed.bin".to_string()
    } else {
        cleaned.join("/")
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_known_vector() {
        // "123456789" 的标准 CRC-32 是 0xCBF43926
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn zip_has_end_of_central_directory_and_names() {
        let mut z = ZipBuilder::new();
        z.add("a.txt", b"hello".to_vec());
        z.add_json("b/c.json", &serde_json::json!({ "k": 1 }));
        let bytes = z.finish();
        assert_eq!(&bytes[..4], &[0x50, 0x4b, 0x03, 0x04], "local header 魔数");
        // EOCD 在末尾 22 字节内
        let tail = &bytes[bytes.len() - 22..];
        assert_eq!(&tail[..4], &[0x50, 0x4b, 0x05, 0x06]);
        let count = u16::from_le_bytes([tail[10], tail[11]]);
        assert_eq!(count, 2, "EOCD 里的条目数");
        // 文件名以明文存放（STORED）
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("a.txt") && text.contains("b/c.json"));
    }

    /// 诊断包的 name 来自查询参数：条目名必须被清洗，否则解压写到包外（zip-slip）。
    #[test]
    fn entry_names_cannot_escape_the_archive() {
        let mut z = ZipBuilder::new();
        z.add("job/../../../../.ssh/authorized_keys", b"x".to_vec());
        z.add("job/a/b.json", b"{}".to_vec());
        z.add("../\\evil.sh", b"x".to_vec());
        let bytes = z.finish();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains(".."), "条目名里不允许出现 ..");
        assert!(!text.contains('\\'), "条目名里不允许出现反斜杠");
        assert!(text.contains("job/a/b.json"), "正常条目要保持原样");
    }
    #[test]
    fn empty_zip_is_still_valid() {
        let bytes = ZipBuilder::new().finish();
        assert_eq!(bytes.len(), 22);
    }
}
