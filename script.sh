ffmpeg -f s16le -ar 44100 -ac 2 -i track_20251205_171803.pcm output.wav
ffmpeg -f s16le -ar 44100 -ac 2 -i track_20251205_171803.pcm output.wav && ffplay output.wav