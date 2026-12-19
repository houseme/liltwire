// Payload codec for a trusted generated schema. Wrap frames using your transport.
type Shape = string | { fields: [string, Shape][] } | { tuple: Shape[] } | { list: Shape } | { option: Shape };
type Route = {name: string, request: Shape, response: Shape};
type Push = {name: string, body: Shape};
function check(ok: unknown): asserts ok {
    if (!ok) throw Error("Invalid Liltwire message");
}
function fixed(n: bigint, bytes: number): number[] {
    check(typeof n === "bigint" && n >= 0n && n < (1n << BigInt(bytes * 8)));
    return Array.from({length: bytes}, (_, i) => Number((n >> BigInt(i*8)) & 255n));
}
function size(t: string) { return t === "usize" ? 64 : Number(t.slice(1)); }
function put(t: Shape, v: unknown, out: number[]) {
    check(out.length <= 32768);
    if (typeof t !== "string") {
        if ("fields" in t) {
            check(v && typeof v === "object");
            for (const [k, shape] of t.fields) put(shape, (v as Record<string, unknown>)[k], out);
        } else if ("option" in t) {
            out.push(v === null ? 0 : 1);
            if (v === null) return;
            // Distinguish Some(None) from None without changing the wire.
            if (typeof t.option !== "string" && "option" in t.option) {
                check(typeof v === "object" && "some" in v);
                put(t.option, v.some, out);
            } else {
                put(t.option, v, out);
            }
        } else if ("list" in t) {
            check(Array.isArray(v) && v.length <= 32768);
            put("usize", v.length, out);
            for (const e of v) put(t.list, e, out);
        } else {
            check(Array.isArray(v) && t.tuple.length === v.length);
            t.tuple.forEach((e, i) => put(e, v[i], out));
        }
    } else if (t === "String") {
        check(typeof v === "string" && v.length <= 32768);
        const data = new TextEncoder().encode(v);
        check(data.length <= 32768);
        put("usize", data.length, out);
        out.push(...data);
    } else if (t === "bool") {
        check(typeof v === "boolean");
        out.push(Number(v));
    } else {
        check(typeof v === "bigint" || (typeof v === "number" && Number.isSafeInteger(v)));
        let n = BigInt(v);
        const bits = size(t);
        if (t[0] === "i") {
            check(BigInt.asIntN(bits, n) === n);
            n = bits === 8 ? BigInt.asUintN(8,n) : ((n << 1n) ^ (n >> BigInt(bits-1)));
        }
        check(BigInt.asUintN(bits,n) === n);
        while (bits > 8 && n >= 128n) { out.push(Number(n & 127n) | 128); n >>= 7n; }
        out.push(Number(n));
    }
}
class Reader {
    i = 0;
    remaining = 65536;
    constructor(readonly data: Uint8Array) { check(data.length <= 32768); }
    byte() { check(this.i < this.data.length); return this.data[this.i++]; }
    read(t: Shape): unknown {
        check(--this.remaining >= 0);
        if (typeof t !== "string") {
            if ("fields" in t) return Object.fromEntries(t.fields.map(([k,v]) => [k,this.read(v)]));
            if ("tuple" in t) return t.tuple.map(e => this.read(e));
            if ("option" in t) {
                if (!this.read("bool")) return null;
                const value = this.read(t.option);
                return typeof t.option !== "string" && "option" in t.option ? {some: value} : value;
            }
            const len = Number(this.read("usize"));
            check(len <= 32768);
            return Array.from({length:len}, () => this.read(t.list));
        }
        if (t === "bool") { const x=this.byte(); check(x<=1); return x===1; }
        if (t === "String") {
            const n=Number(this.read("usize"));
            check(n <= this.data.length-this.i);
            return new TextDecoder("utf-8",{fatal:true,ignoreBOM:true}).decode(this.data.subarray(this.i,this.i+=n));
        }
        const bits=size(t);
        let n=0n;
        if (bits===8) n=BigInt(this.byte());
        else for (let i=0;;i+=7) {
            check(i<bits);
            const b=this.byte();
            n|=BigInt(b&127)<<BigInt(i);
            if (b<128) break;
        }
        check(BigInt.asUintN(bits,n)===n);
        if (t[0]==="i") n=bits===8 ? BigInt.asIntN(8,n) : (n>>1n)^(-(n&1n));
        return bits===64 ? n : Number(n);
    }
    decode(t: Shape) {
        const value=this.read(t);
        check(this.i===this.data.length);
        return value;
    }
}
export function login(credential: Uint8Array) {
    check(credential.length>0 && credential.length<=4096);
    return Uint8Array.of(1,...credential);
}
export function resume(player: bigint, ticket: Uint8Array) {
    check(player>0n && ticket.length===32);
    return Uint8Array.of(2,...fixed(player,8),...ticket);
}
function view(data: Uint8Array) { return new DataView(data.buffer,data.byteOffset,data.length); }
export function welcome(data: Uint8Array) {
    check(data[0]===0x81 && (data.length===65 || data.length===69));
    const v=view(data);
    const player=v.getBigUint64(1,true), room=v.getBigUint64(9,true), generation=v.getBigUint64(17,true);
    const ttl=data.length===69 ? v.getUint32(65,true) : undefined;
    check(player && room && generation && (ttl===undefined || ttl>0 && ttl<=3600));
    return {player,room,generation,sequence:v.getBigUint64(25,true),ticket:data.slice(33,65),ttl};
}
export function request(id: number, sequence: bigint, payload: unknown) {
    check(sequence>0n && routes[id]);
    const data:number[]=[];
    put(routes[id].request,payload,data);
    check(data.length<=32768);
    return Uint8Array.of(...fixed(sequence,8),...fixed(BigInt(id),2),...data);
}
export function reply(data: Uint8Array, id: number, sequence: bigint) {
    check(data.length>=12 && data[0]===0x82 && sequence>0n && routes[id]);
    check(view(data).getBigUint64(1,true)===sequence && view(data).getUint16(9,true)===id);
    const status=data[11];
    if (status) { check(status<=7 && data.length===12); return {status}; }
    return {status,value:new Reader(data.subarray(12)).decode(routes[id].response)};
}
export function push(data: Uint8Array) {
    check(data.length>=3 && data[0]===0x84);
    const id=view(data).getUint16(1,true);
    check(events[id]);
    return {id,value:new Reader(data.subarray(3)).decode(events[id].body)};
}

export function heartbeat() { return Uint8Array.of(4); }
export function logout() { return Uint8Array.of(3); }
export function renew(ticket: Uint8Array) {
    check(ticket.length === 32);
    const frame = new Uint8Array(43);
    frame[10] = 5;
    frame.set(ticket, 11);
    return frame;
}
export function control(data: Uint8Array) {
    if (data.length === 1) {
        if (data[0] === 0x83) return {kind: "loggedOut" as const};
        if (data[0] === 0x85) return {kind: "heartbeat" as const};
        if (data[0] === 0x87) return {kind: "renewDenied" as const};
    }
    if (data.length === 5 && data[0] === 0x88) {
        const retryMs = view(data).getUint32(1,true);
        check(retryMs > 0);
        return {kind: "full" as const, retryMs};
    }
    check(data.length === 37 && data[0] === 0x86);
    const ttl = view(data).getUint32(1,true);
    check(ttl > 0 && ttl <= 3600);
    return {kind: "renewed" as const, ttl, ticket: data.slice(5)};
}
