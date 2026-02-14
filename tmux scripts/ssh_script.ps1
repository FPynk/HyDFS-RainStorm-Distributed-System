# === config ===
$NetId    = "acloh2"
$Password = "Kipaahe12345678("      # plaintext; remove after use
$PubKey   = "$env:USERPROFILE\.ssh\id_ed25519_cs425.pub"

# PuTTY paths
$Plink = "C:\Program Files\PuTTY\plink.exe"
$Pscp  = "C:\Program Files\PuTTY\pscp.exe"

# VM list (8801..8810)
$Hosts = 1..10 | ForEach-Object { "fa25-cs425-88{0:D2}.cs.illinois.edu" -f $_ }

# sanity
if (!(Test-Path $Plink) -or !(Test-Path $Pscp)) { throw "Putty not found: $Plink / $Pscp" }
if (!(Test-Path $PubKey)) { throw "Pubkey not found: $PubKey" }

foreach ($H in $Hosts) {
  $Target = "$NetId@${H}"
  Write-Host ">> $H"

  # 0) PRIME host key (NO -batch): auto-answer 'y'
  try {
    "y`n" | & $Plink @('-ssh','-P','22','-pw', $Password, $Target, 'exit') 2>$null
  } catch { }

  # 1) COPY pubkey to /tmp (batch mode ok now)
  & $Pscp @('-batch','-P','22','-pw', $Password, $PubKey, "${Target}:/tmp/cs425.pub")

  # 2) APPEND to authorized_keys and fix perms
  # IMPORTANT: the command after -lc must be ONE quoted string
  $Cmd = "mkdir -p ~/.ssh && chmod 700 ~/.ssh && " +
         "touch ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys && " +
         "cat /tmp/cs425.pub >> ~/.ssh/authorized_keys && rm /tmp/cs425.pub"

  & $Plink @(
      '-batch','-ssh','-P','22','-pw', $Password, $Target,
      "bash -lc '$Cmd'"
    )
}

Write-Host "Done. Keys installed; future ssh/scp can be passwordless if your key is in ssh-agent."
