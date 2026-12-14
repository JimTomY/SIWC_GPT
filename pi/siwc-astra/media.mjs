import {open, writeFile} from 'node:fs/promises';
import {constants} from 'node:fs';
import {resolve, extname} from 'node:path';
import {randomUUID} from 'node:crypto';

const formats = {
    '.png': ['image/png', b => b.subarray(0,8).equals(Buffer.from('89504e470d0a1a0a','hex'))],
    '.jpg': ['image/jpeg', b => b[0]===255 && b[1]===216 && b[2]===255],
    '.webp': ['image/webp', b => b.toString('ascii',0,4)==='RIFF' && b.toString('ascii',8,12)==='WEBP'],
    '.wav': ['audio/wav', b => b.toString('ascii',0,4)==='RIFF' && b.toString('ascii',8,12)==='WAVE'],
    '.mp3': ['audio/mpeg', b => b.toString('ascii',0,3)==='ID3' || (b[0]===255 && (b[1]&224)===224)],
    '.ogg': ['audio/ogg', b => b.toString('ascii',0,4)==='OggS'],
    '.m4a': ['audio/mp4', b => b.toString('ascii',4,8)==='ftyp'],
};
formats['.jpeg'] = formats['.jpg'];
const limit = 20 * 1024 * 1024;
export const mediaUsage = '/astra-media audio|image <本地文件路径> -- <问题> 或 /astra-media video file-… -- <问题>';
export function parseMedia(args) {
    const match = /^(audio|image|video)\s+(.+?)\s+--\s+([\s\S]+)$/.exec(args.trim());
    if (!match || !match[3].trim()) throw Error(mediaUsage);
    const [,kind,file,question] = match;
    const source = file.trim().replace(/^"(.*)"$/, '$1');
    if (!source || /[\x00-\x1f\x7f]/.test(source) || /^[\\/]{2}/.test(source)) throw Error(mediaUsage);
    if (kind === 'video' && !/^file-[\w-]{1,180}$/.test(source)) throw Error('视频模式需要同一上游账号已有的 file-ID，不会上传本地视频。');
    return {kind, source, question};
}

export async function attachment({kind, source}, cwd) {
    const tag = `[astra-${kind}:${randomUUID()}]`;
    if (kind === 'video') return {tag, part:{type:'input_video_reference', execution:'server', file_id:source},
        tool:{type:'video_read', execution:'server'}};
    const fmt = formats[extname(source).toLowerCase()];
    if (!fmt || !fmt[0].startsWith(kind+'/')) throw Error('支持 WAV/MP3/M4A/OGG、PNG/JPEG/WebP。');
    const file = await open(resolve(cwd,source), constants.O_RDONLY | constants.O_NONBLOCK);
    try {
        const st = await file.stat();
        if (!st.isFile() || st.size < 8 || st.size > limit) throw Error('仅接收不超过 20 MiB 的普通文件。');
        const buf = Buffer.alloc(st.size);
        let n=0;
        while (n<buf.length) {
            const {bytesRead} = await file.read(buf,n,buf.length-n,n);
            if (!bytesRead) throw Error('文件读取不完整。');
            n+=bytesRead;
        }
        if (!fmt[1](buf)) throw Error('媒体格式和扩展名不匹配。');
        const url = `data:${fmt[0]};base64,${buf.toString('base64')}`;
        return {tag, part:kind==='image' ? {type:'input_image', image_url:url, detail:'original'} :
            {type:'input_audio', audio_url:url}};
    } finally { await file.close(); }
}

export async function saveImage(data, cwd, path) {
    if (!data || typeof data !== 'string' || data.length > 24*1024*1024) throw Error('没有可用的 PNG 结果。');
    if (!path || !/\.png$/i.test(path) || /^[\\/]{2}/.test(path)) throw Error('/astra-save-image <新的本地 .png 路径>');
    const buf = Buffer.from(data,'base64');
    if (!formats['.png'][1](buf)) throw Error('上游结果不是 PNG。');
    await writeFile(resolve(cwd,path),buf,{flag:'wx',mode:0o600});
}
