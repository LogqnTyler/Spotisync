"""Playback formats shared by conversion, publication, and cloud uploads."""

EXTENSIONS = {"ogg": ".ogg", "mp3": ".mp3", "aac": ".m4a", "wav": ".wav", "flac": ".flac"}
ENCODERS = {"ogg": "copy", "mp3": "libmp3lame", "aac": "aac", "wav": "pcm_s16le", "flac": "flac"}
CODECS = {"ogg": "vorbis", "mp3": "mp3", "aac": "aac", "wav": "pcm_s16le", "flac": "flac"}
ID3_FORMATS = {"mp3", "wav"}
