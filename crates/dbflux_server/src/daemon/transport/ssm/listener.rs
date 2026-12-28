//! Who listens on a loopback port, from the kernel's tables.

/// The kernel's table of this process's network namespace. The IPv6 one is
/// read beside it.
#[derive(Clone, Copy)]
pub(crate) struct SocketTable(pub(crate) &'static str);

impl Default for SocketTable {
    fn default() -> Self {
        Self("/proc/self/net/tcp")
    }
}

impl SocketTable {
    /// Whether something accepts a connection to `127.0.0.1:port` and every
    /// such listener belongs to a process of `group`. The error says the table
    /// could not be read, so nobody can tell.
    #[cfg(target_os = "linux")]
    pub(super) fn is_owned_by(self, port: u16, group: Option<i32>) -> Result<bool, String> {
        let listening = self.listeners_of(port)?;
        let Some(group) = group else {
            return Ok(false);
        };
        if listening.is_empty() {
            return Ok(false);
        }
        let owned = sockets_of_group(group);
        Ok(listening.iter().all(|inode| owned.contains(inode)))
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn is_owned_by(self, _port: u16, _group: Option<i32>) -> Result<bool, String> {
        Err(format!("this system has no {}", self.0))
    }

    /// The socket inodes that listen on an address `127.0.0.1:port` reaches:
    /// the loopback itself, any IPv4 address, or a dual-stack or mapped IPv6
    /// one.
    #[cfg(target_os = "linux")]
    fn listeners_of(self, port: u16) -> Result<Vec<u64>, String> {
        const V4: [&str; 2] = ["0100007F", "00000000"];
        const V6: [&str; 2] = [
            "00000000000000000000000000000000",
            "0000000000000000FFFF00000100007F",
        ];
        let v6_table = format!("{}6", self.0);
        let mut inodes = Vec::new();
        for (table, addresses) in [(self.0, V4), (v6_table.as_str(), V6)] {
            let content = match std::fs::read_to_string(table) {
                Ok(content) => content,
                // A kernel without IPv6 has no table for it.
                Err(error) if table != self.0 && error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => {
                    return Err(format!(
                        "the server cannot read {table} ({}), so it cannot tell who listens on \
                         the tunnel's port; a sandbox that hides /proc/net does this",
                        error.kind()
                    ));
                }
            };
            for line in content.lines().skip(1) {
                let fields: Vec<&str> = line.split_whitespace().collect();
                // Column 3 is the state (0A is LISTEN); column 9 is the inode.
                let (Some(local), Some(&"0A"), Some(inode)) =
                    (fields.get(1), fields.get(3), fields.get(9))
                else {
                    continue;
                };
                let matches = local.split_once(':').is_some_and(|(address, listening)| {
                    addresses.contains(&address) && u16::from_str_radix(listening, 16) == Ok(port)
                });
                if let (true, Ok(inode)) = (matches, inode.parse::<u64>()) {
                    inodes.push(inode);
                }
            }
        }
        Ok(inodes)
    }
}

/// The socket inodes the processes of `group` hold open.
#[cfg(target_os = "linux")]
fn sockets_of_group(group: i32) -> Vec<u64> {
    let Ok(processes) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    processes
        .filter_map(Result::ok)
        .filter(|process| {
            std::fs::read_to_string(process.path().join("stat"))
                .ok()
                .and_then(|stat| group_of(&stat))
                == Some(group)
        })
        .filter_map(|process| std::fs::read_dir(process.path().join("fd")).ok())
        .flatten()
        .filter_map(|open| {
            let target = std::fs::read_link(open.ok()?.path()).ok()?;
            target
                .to_str()?
                .strip_prefix("socket:[")?
                .strip_suffix(']')?
                .parse()
                .ok()
        })
        .collect()
}

/// The process group in a `/proc/<pid>/stat` line. The command name before it
/// may hold spaces and parentheses, so the fields are counted from its end.
#[cfg(target_os = "linux")]
fn group_of(stat: &str) -> Option<i32> {
    let (_, after_name) = stat.rsplit_once(')')?;
    after_name.split_whitespace().nth(2)?.parse().ok()
}
