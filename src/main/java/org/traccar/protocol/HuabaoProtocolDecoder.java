/*
 * Copyright 2015 - 2024 Anton Tananaev (anton@traccar.org)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.traccar.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.traccar.BaseProtocolDecoder;
import org.traccar.config.Keys;
import org.traccar.helper.BufferUtil;
import org.traccar.model.WifiAccessPoint;
import org.traccar.session.DeviceSession;
import org.traccar.NetworkMessage;
import org.traccar.Protocol;
import org.traccar.helper.BcdUtil;
import org.traccar.helper.BitUtil;
import org.traccar.helper.Checksum;
import org.traccar.helper.DateBuilder;
import org.traccar.helper.UnitsConverter;
import org.traccar.helper.DateUtil;
import org.traccar.model.CellTower;
import org.traccar.model.Command;
import org.traccar.model.Network;
import org.traccar.model.Position;

import java.net.SocketAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.Date;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

public class HuabaoProtocolDecoder extends BaseProtocolDecoder {

    private static final Logger LOGGER = LoggerFactory.getLogger(HuabaoProtocolDecoder.class);

    public HuabaoProtocolDecoder(Protocol protocol) {
        super(protocol);
    }

    private static String hex(ByteBuf buf, int index, int length) {
        int safeLength = Math.max(0, Math.min(length, buf.writerIndex() - index));
        return ByteBufUtil.hexDump(buf, index, safeLength);
    }

    public static final int MSG_TERMINAL_GENERAL_RESPONSE = 0x0001;
    public static final int MSG_GENERAL_RESPONSE = 0x8001;
    public static final int MSG_GENERAL_RESPONSE_2 = 0x4401;
    public static final int MSG_HEARTBEAT = 0x0002;
    public static final int MSG_HEARTBEAT_2 = 0x0506;
    public static final int MSG_TERMINAL_REGISTER = 0x0100;
    public static final int MSG_TERMINAL_REGISTER_RESPONSE = 0x8100;
    public static final int MSG_TERMINAL_CONTROL = 0x8105;
    public static final int MSG_VIDEO_REQUEST = 0x9101;
    public static final int MSG_VIDEO_CONTROL = 0x9102;
    public static final int MSG_VIDEO_PLAYBACK = 0x9201;
    public static final int MSG_VIDEO_LIST = 0x9205;
    public static final int MSG_VIDEO_UPLOAD = 0x9206;
    public static final int MSG_VIDEO_UPLOAD_COMPLETE = 0x1206;
    public static final int MSG_VIDEO_LIST_RESPONSE = 0x1205;
    public static final int MSG_TERMINAL_AUTH = 0x0102;
    public static final int MSG_LOCATION_REPORT = 0x0200;
    public static final int MSG_LOCATION_BATCH_2 = 0x0210;
    public static final int MSG_ACCELERATION = 0x2070;
    public static final int MSG_LOCATION_REPORT_2 = 0x5501;
    public static final int MSG_LOCATION_REPORT_BLIND = 0x5502;
    public static final int MSG_LOCATION_BATCH = 0x0704;
    public static final int MSG_OIL_CONTROL = 0XA006;
    public static final int MSG_TIME_SYNC_REQUEST = 0x0109;
    public static final int MSG_TIME_SYNC_RESPONSE = 0x8109;
    public static final int MSG_PHOTO = 0x8888;
    public static final int MSG_TRANSPARENT = 0x0900;
    public static final int MSG_PARAMETER_SETTING = 0x0310;
    public static final int MSG_SEND_TEXT_MESSAGE = 0x8300;
    public static final int MSG_REPORT_TEXT_MESSAGE = 0x6006;
    public static final int MSG_CONFIGURATION_PARAMETERS = 0x8103;
    public static final int MSG_COMMAND_RESPONSE = 0x0701;
    public static final int MSG_DRIVER_IDENTITY = 0x0702;

    public static final int RESULT_SUCCESS = 0;

    private int delimiter = 0x7e;

    public boolean isAlternative() {
        return delimiter == 0xe7;
    }

    public static ByteBuf formatMessage(int delimiter, int type, ByteBuf id, boolean shortIndex, ByteBuf data) {
        ByteBuf buf = Unpooled.buffer();
        buf.writeByte(delimiter);
        buf.writeShort(type);
        buf.writeShort(data.readableBytes());
        buf.writeBytes(id);
        if (shortIndex) {
            buf.writeByte(1);
        } else {
            buf.writeShort(0);
        }
        buf.writeBytes(data);
        data.release();
        buf.writeByte(Checksum.xor(buf.nioBuffer(1, buf.readableBytes() - 1)));
        buf.writeByte(delimiter);
        return buf;
    }

    private void sendGeneralResponse(
            Channel channel, SocketAddress remoteAddress, ByteBuf id, int type, int index) {
        if (channel != null) {
            ByteBuf response = Unpooled.buffer();
            response.writeShort(index);
            response.writeShort(type);
            response.writeByte(RESULT_SUCCESS);
            channel.writeAndFlush(new NetworkMessage(
                    formatMessage(delimiter, MSG_GENERAL_RESPONSE, id, false, response), remoteAddress));
        }
    }

    private void sendGeneralResponse2(
            Channel channel, SocketAddress remoteAddress, ByteBuf id, int type) {
        if (channel != null) {
            ByteBuf response = Unpooled.buffer();
            response.writeShort(type);
            response.writeByte(RESULT_SUCCESS);
            channel.writeAndFlush(new NetworkMessage(
                    formatMessage(delimiter, MSG_GENERAL_RESPONSE_2, id, true, response), remoteAddress));
        }
    }

    private void decodeAlarm(DeviceSession deviceSession, Position position, String model, long value) {
        long parsedMask;
        if (model != null && Set.of("G-360P", "G-508P").contains(model)) {
            parsedMask = (1L << 0) | (1L << 1) | (1L << 4);
            if (BitUtil.check(value, 0) || BitUtil.check(value, 4)) {
                position.addAlarm(Position.ALARM_REMOVING);
            }
            if (BitUtil.check(value, 1)) {
                position.addAlarm(Position.ALARM_TAMPERING);
            }
        } else if (model != null && Set.of("AL300", "GL100").contains(model)) {
            parsedMask = 1L << 16;
            if (BitUtil.check(value, 16)) {
                position.addAlarm(Position.ALARM_MOVEMENT);
            }
        } else {
            parsedMask = (1L << 0) | (1L << 1) | (1L << 4) | (1L << 5) | (1L << 7) | (1L << 8)
                    | (1L << 9) | (1L << 10) | (1L << 11) | (1L << 15) | (1L << 16) | (1L << 17)
                    | (1L << 18) | (1L << 20) | (1L << 28);
            if (BitUtil.check(value, 0)) {
                position.addAlarm(Position.ALARM_SOS);
            }
            if (BitUtil.check(value, 1)) {
                position.addAlarm(Position.ALARM_OVERSPEED);
            }
            if (BitUtil.check(value, 5)) {
                position.addAlarm(Position.ALARM_GPS_ANTENNA_CUT);
            }
            if (BitUtil.check(value, 4) || BitUtil.check(value, 9)
                    || BitUtil.check(value, 10) || BitUtil.check(value, 11)) {
                position.addAlarm(Position.ALARM_FAULT);
            }
            if (BitUtil.check(value, 7) || BitUtil.check(value, 18)) {
                position.addAlarm(Position.ALARM_LOW_BATTERY);
            }
            if (BitUtil.check(value, 8)) {
                position.addAlarm(Position.ALARM_POWER_OFF);
            }
            if (BitUtil.check(value, 15)) {
                position.addAlarm(Position.ALARM_VIBRATION);
            }
            if (BitUtil.check(value, 16) || BitUtil.check(value, 17)) {
                position.addAlarm(Position.ALARM_TAMPERING);
            }
            if (BitUtil.check(value, 20)) {
                position.addAlarm(Position.ALARM_GEOFENCE);
            }
            if (BitUtil.check(value, 28)) {
                position.addAlarm(Position.ALARM_MOVEMENT);
            }
            if (model == null || !model.equals("VL300")) {
                parsedMask |= (1L << 29) | (1L << 30);
                // The G40 camera keeps bit 30 set on every report, so it is not an accident there
                boolean rollover = BitUtil.check(value, 30) && !"G40".equals(model);
                if (BitUtil.check(value, 29) || rollover) {
                    position.addAlarm(Position.ALARM_ACCIDENT);
                }
            }
        }
        long unparsed = value & ~parsedMask;
        if (unparsed != 0) {
            LOGGER.warn("Huabao [{}] unparsed alarm bits {} (raw {})",
                    deviceSession.getUniqueId(), String.format("0x%08x", unparsed), String.format("0x%08x", value));
        }
    }

    private int readSignedWord(ByteBuf buf) {
        int value = buf.readUnsignedShort();
        return BitUtil.check(value, 15) ? -BitUtil.to(value, 15) : BitUtil.to(value, 15);
    }

    private Date readDate(ByteBuf buf, TimeZone timeZone) {
        DateBuilder dateBuilder = new DateBuilder(timeZone)
                .setYear(BcdUtil.readInteger(buf, 2))
                .setMonth(BcdUtil.readInteger(buf, 2))
                .setDay(BcdUtil.readInteger(buf, 2))
                .setHour(BcdUtil.readInteger(buf, 2))
                .setMinute(BcdUtil.readInteger(buf, 2))
                .setSecond(BcdUtil.readInteger(buf, 2));
        return dateBuilder.getDate();
    }

    private static final String[] ADAS_ALARM_TYPES = {
            null, "forwardCollision", "laneDeparture", "followingDistance", "pedestrianCollision",
            "frequentLaneChange", "roadSignOverrun", "obstacle",
    };

    private static final String[] DMS_ALARM_TYPES = {
            null, "fatigue", "phoneUse", "smoking", "distraction", "driverAbnormal",
            "handsOffWheel", "driverChange",
    };

    private void decodeActiveSafety(Position position, ByteBuf buf, boolean adas) {

        // T/JSATL12 active-safety alarm body (0x64 ADAS, 0x65 DSM), 47 bytes.
        // The additional-info loop resets to the item boundary afterwards, so it
        // is safe to read only the useful fields.
        long alarmId = buf.readUnsignedInt();
        int flag = buf.readUnsignedByte(); // 0 = point event, 1 = start, 2 = end
        int type = buf.readUnsignedByte();
        int level = buf.readUnsignedByte();

        String prefix = adas ? "adas" : "dms";
        position.set(prefix + "Alarm", type);
        position.set(prefix + "AlarmLevel", level);
        if (flag == 1) {
            position.set(prefix + "AlarmFlag", "start");
        } else if (flag == 2) {
            position.set(prefix + "AlarmFlag", "end");
        }

        String[] names = adas ? ADAS_ALARM_TYPES : DMS_ALARM_TYPES;
        String name = type >= 0 && type < names.length ? names[type] : null;
        if (name != null) {
            position.set(prefix + "AlarmType", name);
        }

        if (adas) {
            position.set("adasFrontSpeed", buf.readUnsignedByte());
            position.set("adasFrontDistance", buf.readUnsignedByte());
            int deviation = buf.readUnsignedByte();
            if (deviation == 1) {
                position.set("adasDeviation", "left");
            } else if (deviation == 2) {
                position.set("adasDeviation", "right");
            }
            buf.skipBytes(2); // road sign type and data
        } else {
            int fatigue = buf.readUnsignedByte();
            if (type == 1 && fatigue > 0) {
                position.set("fatigueDegree", fatigue);
            }
            buf.skipBytes(4); // reserved
        }

        buf.skipBytes(1 + 2 + 4 + 4 + 6 + 2); // speed, altitude, lat, lon, time, vehicle status

        // Alarm identification number (16 bytes): terminal id (7), time (6),
        // sequence (1), attachment count (1), reserved (1). The whole block, hex
        // encoded, is the id the VIDEOUPLOAD / 0x9208 attachment request uses.
        position.set("alarmIndex", (int) (alarmId & 0xFFFFFFFFL));
        if (buf.readableBytes() >= 16) {
            byte[] identifier = new byte[16];
            buf.readBytes(identifier);
            position.set("alarmIdentifier", ByteBufUtil.hexDump(identifier));
            position.set("alarmSequence", identifier[13] & 0xFF);
            position.set("alarmAttachments", identifier[14] & 0xFF);
        }

        // One alarm per ADAS/DMS type (dmsFatigue, dmsPhoneUse, adasLaneDeparture...) so
        // each can have its own alert.
        if (name != null) {
            position.addAlarm(prefix + Character.toUpperCase(name.charAt(0)) + name.substring(1));
        } else {
            position.addAlarm(Position.ALARM_GENERAL);
        }
    }

    // Vendor alarm extensions 0xA4, 0xA5 and 0xA8 seen on a Hikvision camera (no T/JSATL12 0x64/0x65 items).
    // They share a layout: alarm id (4), flag (1), type (1), level (1), alarm specific bytes (4 for 0xA4,
    // 1 for 0xA5, 9 for 0xA8), speed (1), altitude (2), latitude (4), longitude (4), time (6), vehicle
    // status (2), identifier string (1 length + ASCII), then an undocumented tail kept as hex. Type numbers
    // are only meaningful together with the extension id, and their meanings are not known yet, so the
    // raw numbers are exposed.
    private void decodeVendorAlarm(Position position, ByteBuf buf, int length, int extension) {
        int extra = switch (extension) {
            case 0xA4 -> 4;
            case 0xA8 -> 9;
            default -> 1;
        };
        if (length < 27 + extra + 1) {
            return;
        }
        int endIndex = buf.readerIndex() + length;
        position.set("alarmIndex", (int) buf.readUnsignedInt());
        int flag = buf.readUnsignedByte(); // 0 = point event, 1 = start, 2 = end
        position.set("vendorAlarmExt", String.format("%02x", extension));
        position.set("vendorAlarmType", buf.readUnsignedByte());
        position.set("vendorAlarmLevel", buf.readUnsignedByte());
        buf.skipBytes(extra + 1 + 2 + 4 + 4 + 6 + 2); // specific bytes, speed, altitude, lat, lon, time, status
        if (flag == 1) {
            position.set("vendorAlarmFlag", "start");
        } else if (flag == 2) {
            position.set("vendorAlarmFlag", "end");
        }
        int idLength = buf.readUnsignedByte();
        String alarm = Position.ALARM_GENERAL;
        if (buf.readerIndex() + idLength <= endIndex) {
            String identifier = buf.readCharSequence(idLength, StandardCharsets.US_ASCII).toString();
            position.set("vendorAlarmId", identifier);
            if (buf.readerIndex() < endIndex) {
                position.set("vendorAlarmInfo",
                        ByteBufUtil.hexDump(buf, buf.readerIndex(), endIndex - buf.readerIndex()));
            }
            alarm = decodeVendorAlarmCode(position, extension, identifier);
        }
        position.addAlarm(alarm);
    }

    // The identifier is <terminal>_<channel>_<time>_<n>_<code>, e.g. JA5057009_02_20261124182427_01_67. The code
    // is the camera's own alarm code and, unlike the type number, is unique across the three extensions. 0xA5
    // alarms come from the cabin camera (DMS), 0xA4 and 0xA8 from the road camera (ADAS). They are also exposed
    // as dmsAlarm / adasAlarm so the web UI lists them; only the codes seen with a known cause are named.
    private String decodeVendorAlarmCode(Position position, int extension, String identifier) {
        String[] parts = identifier.split("_");
        if (parts.length < 5 || !parts[1].matches("\\d+") || !parts[parts.length - 1].matches("\\d+")) {
            return Position.ALARM_GENERAL;
        }
        int code = Integer.parseInt(parts[parts.length - 1]);
        position.set("vendorAlarmChannel", Integer.parseInt(parts[1]));
        position.set("vendorAlarmCode", code);
        String prefix = extension == 0xA5 ? "dms" : "adas";
        position.set(prefix + "Alarm", code);
        position.set(prefix + "AlarmLevel", position.getInteger("vendorAlarmLevel"));
        String name = null;
        if (extension == 0xA5) { // cabin camera codes confirmed on video
            name = switch (code) {
                case 60 -> "eyesClosed"; // driver with eyes shut
                case 61 -> "phoneUse"; // driver on the phone
                case 66 -> "seatBelt"; // no belt across the driver
                case 67 -> "fatigue"; // yawning
                default -> null;
            };
        } else if (extension == 0xA4 && code == 84) {
            name = "followingDistance"; // a car close ahead at speed, on both occasions seen on video
        } else if (extension == 0xA4 && code == 80) {
            // harsh braking again (confirmed from the camera's spoken alert): the 0xA4 report of the same braking
            // the 0xA8 code 52 reports 1 to 2 s later
            position.set(prefix + "AlarmType", "harshBraking");
            return Position.ALARM_BRAKING;
        } else if (extension == 0xA8 && (code == 51 || code == 52)) {
            // driving behavior, standard Traccar alarms so events and notifications work. Read from the vehicle
            // speed on the camera video around each alarm: 51 (3 of 3) climbs 20 to 40 km/h in 4 s, 52 (4 of 4)
            // collapses to a near stop.
            boolean braking = code == 52;
            position.set(prefix + "AlarmType", braking ? "harshBraking" : "harshAcceleration");
            return braking ? Position.ALARM_BRAKING : Position.ALARM_ACCELERATION;
        }
        if (name != null) {
            position.set(prefix + "AlarmType", name);
            return prefix + Character.toUpperCase(name.charAt(0)) + name.substring(1);
        }
        return Position.ALARM_GENERAL;
    }

    private static boolean isVideoResponse(int responseType) {
        return responseType == MSG_VIDEO_REQUEST
                || responseType == MSG_VIDEO_CONTROL
                || responseType == MSG_VIDEO_PLAYBACK
                || responseType == MSG_VIDEO_LIST
                || responseType == MSG_VIDEO_UPLOAD;
    }

    // Folder the camera uploads to: /<imei>/<channel>-<start ms>-<end ms>-<requested at ms>-<alarm type>/. The first
    // four parts are the layout the backend's recordings dialog and sync use; the type (fatigue, seatBelt, dms60...)
    // makes the clip self-describing, and keeps the backend from treating it as a synced recording.
    static String clipPath(String uniqueId, int channel, long start, long end, long requestedAt, String type) {
        return "/" + uniqueId.replaceAll("[^A-Za-z0-9._-]", "_") + "/" + channel + "-" + start + "-" + end + "-"
                + requestedAt + "-" + type.replaceAll("[^A-Za-z0-9]", "") + "/";
    }

    // Named alarm (dmsAlarmType / adasAlarmType), else the camera's raw code per camera: dms60, adas52.
    static String alarmType(Position position) {
        String type = position.getString("dmsAlarmType");
        if (type == null) {
            type = position.getString("adasAlarmType");
        }
        if (type == null) {
            boolean cabin = position.hasAttribute("dmsAlarm");
            type = (cabin ? "dms" : "adas") + position.getInteger("vendorAlarmCode");
        }
        return type;
    }

    // True, and recorded in `history`, when a clip may be requested now.
    static boolean allowClip(List<Long> history, long now, int intervalSeconds, int maxPerHour) {
        history.removeIf(time -> now - time > 3600_000L);
        if (!history.isEmpty() && now - history.get(history.size() - 1) < intervalSeconds * 1000L) {
            return false;
        }
        if (history.size() >= maxPerHour) {
            return false;
        }
        history.add(now);
        return true;
    }

    // Ask the camera (0x9206) to FTP a clip around a live active-safety alarm. Needs huabao.clip.server, .username
    // and .password; limited per device by .clip.interval and .clip.maxPerHour.
    private void requestAlarmClip(
            Channel channel, SocketAddress remoteAddress, ByteBuf id, DeviceSession deviceSession,
            Position position) {
        if (channel == null || position == null || !position.hasAttribute("vendorAlarmChannel")) {
            return;
        }
        String prefix = getProtocolName();
        String server = getConfig().getString(Keys.PROTOCOL_CLIP_SERVER.withPrefix(prefix));
        String username = getConfig().getString(Keys.PROTOCOL_CLIP_USERNAME.withPrefix(prefix));
        String password = getConfig().getString(Keys.PROTOCOL_CLIP_PASSWORD.withPrefix(prefix));
        // a secret that is not set renders as an empty string in traccar.xml
        if (server == null || server.isBlank() || username == null || username.isBlank()
                || password == null || password.isBlank()) {
            return;
        }
        long now = System.currentTimeMillis();
        long alarmTime = position.getFixTime().getTime();
        if (Math.abs(now - alarmTime) > 10 * 60_000L) {
            return; // an old alarm, e.g. replayed from the camera's buffer
        }
        List<Long> history = deviceSession.get("clipRequests");
        if (history == null) {
            history = new LinkedList<>();
            deviceSession.set("clipRequests", history);
        }
        synchronized (history) {
            if (!allowClip(history, now,
                    getConfig().getInteger(Keys.PROTOCOL_CLIP_INTERVAL.withPrefix(prefix)),
                    getConfig().getInteger(Keys.PROTOCOL_CLIP_MAX_PER_HOUR.withPrefix(prefix)))) {
                return;
            }
        }
        int cameraChannel = position.getInteger("vendorAlarmChannel");
        long start = alarmTime - getConfig().getInteger(Keys.PROTOCOL_CLIP_BEFORE.withPrefix(prefix)) * 1000L;
        long end = alarmTime + getConfig().getInteger(Keys.PROTOCOL_CLIP_AFTER.withPrefix(prefix)) * 1000L;
        String path = clipPath(deviceSession.getUniqueId(), cameraChannel, start, end, now, alarmType(position));

        Command command = new Command();
        command.set(Command.KEY_SERVER, server);
        command.set(Command.KEY_PORT, getConfig().getInteger(Keys.PROTOCOL_CLIP_PORT.withPrefix(prefix)));
        command.set(Command.KEY_USERNAME, username);
        command.set(Command.KEY_PASSWORD, password);
        command.set(Command.KEY_PATH, path);
        command.set(Command.KEY_INDEX, cameraChannel);
        command.set(Command.KEY_START_TIME, DateUtil.formatDate(new Date(start)));
        command.set(Command.KEY_END_TIME, DateUtil.formatDate(new Date(end)));
        command.set(
                Command.KEY_NETWORK_CONDITION,
                getConfig().getInteger(Keys.PROTOCOL_CLIP_NETWORK.withPrefix(prefix)));
        ByteBuf data = Unpooled.buffer();
        HuabaoProtocolEncoder.encodeVideoUploadData(data, command, deviceSession.get(DeviceSession.KEY_TIMEZONE));
        // sendGeneralResponse has consumed `id`, so use a copy of its bytes
        ByteBuf terminal = Unpooled.wrappedBuffer(ByteBufUtil.getBytes(id, 0, id.writerIndex()));
        ByteBuf request = formatMessage(delimiter, MSG_VIDEO_UPLOAD, terminal, false, data);
        // the window runs past the alarm, and the camera can only upload what it has already recorded, so ask once
        // the window is over (a request at the alarm gave a 6 s clip of a 35 s window)
        int delay = getConfig().getInteger(Keys.PROTOCOL_CLIP_DELAY.withPrefix(prefix));
        channel.eventLoop().schedule(
                () -> channel.writeAndFlush(new NetworkMessage(request, remoteAddress)), delay, TimeUnit.SECONDS);
        LOGGER.info("Huabao [{}] alarm clip requested in {} s channel={} code={} path={}",
                deviceSession.getUniqueId(), delay, cameraChannel, position.getInteger("vendorAlarmCode"), path);
    }

    private Position decodeVideoList(DeviceSession deviceSession, ByteBuf buf) {
        if (buf.readableBytes() < 6) {
            return null;
        }

        buf.readUnsignedShort(); // response serial number
        long total = buf.readUnsignedInt();
        TimeZone timeZone = deviceSession.get(DeviceSession.KEY_TIMEZONE);
        StringBuilder resources = new StringBuilder("[");
        long count = 0;
        while (buf.readableBytes() >= 28 && count < total) {
            if (count > 0) {
                resources.append(',');
            }
            resources.append('{');
            resources.append("\"channel\":").append(buf.readUnsignedByte()).append(',');
            resources.append("\"startTime\":").append(readDate(buf, timeZone).getTime()).append(',');
            resources.append("\"endTime\":").append(readDate(buf, timeZone).getTime()).append(',');
            resources.append("\"alarmFlag\":").append(buf.readLong()).append(',');
            resources.append("\"resourceType\":").append(buf.readUnsignedByte()).append(',');
            resources.append("\"streamType\":").append(buf.readUnsignedByte()).append(',');
            resources.append("\"storageType\":").append(buf.readUnsignedByte()).append(',');
            resources.append("\"fileSize\":").append(buf.readUnsignedInt());
            resources.append('}');
            count++;
        }
        resources.append(']');

        Position position = new Position(getProtocolName());
        position.setDeviceId(deviceSession.getDeviceId());
        getLastLocation(position, null);
        position.set("videoResources", resources.toString());
        return position;
    }

    private String decodeId(ByteBuf id) {
        String serial = ByteBufUtil.hexDump(id);
        if (serial.matches("[0-9]+")) {
            return serial;
        } else {
            long imei = id.getUnsignedShort(0);
            imei = (imei << 32) + id.getUnsignedInt(2);
            return String.valueOf(imei) + Checksum.luhn(imei);
        }
    }

    private void decodeObdRt(Position position, String data) {
        String[] values = data.split(",");
        int index = 1; // skip header

        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_POWER, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_RPM, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_OBD_SPEED, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_THROTTLE, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_ENGINE_LOAD, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_COOLANT_TEMP, Integer.parseInt(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_FUEL_CONSUMPTION, Double.parseDouble(values[index - 1])); // instant
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_FUEL_CONSUMPTION, Double.parseDouble(values[index - 1])); // average
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_ODOMETER_TRIP, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_OBD_ODOMETER, Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set("tripFuelUsed", Double.parseDouble(values[index - 1]));
        }
        if (!values[index++].isEmpty()) {
            position.set(Position.KEY_FUEL_USED, Double.parseDouble(values[index - 1]));
        }
    }

    @Override
    protected Object decode(
            Channel channel, SocketAddress remoteAddress, Object msg) throws Exception {

        ByteBuf buf = (ByteBuf) msg;

        if (buf.getByte(buf.readerIndex()) == '(') {
            String sentence = buf.toString(StandardCharsets.US_ASCII);
            if (sentence.contains("BASE,2")) {
                DateFormat dateFormat = new SimpleDateFormat("yyyyMMddHHmmss");
                dateFormat.setTimeZone(TimeZone.getTimeZone("UTC"));
                String response = sentence.replace("TIME", dateFormat.format(new Date()));
                if (channel != null) {
                    channel.writeAndFlush(new NetworkMessage(
                            Unpooled.copiedBuffer(response, StandardCharsets.US_ASCII), remoteAddress));
                }
                return null;
            } else {
                return decodeResult(channel, remoteAddress, sentence);
            }
        }

        delimiter = buf.readUnsignedByte();
        int type = buf.readUnsignedShort();
        int attribute = buf.readUnsignedShort();
        int bodyLength = attribute & 0x3ff;
        ByteBuf id = buf.readSlice(isAlternative() ? 7 : 6);
        int index;
        if (type == MSG_LOCATION_REPORT_2 || type == MSG_LOCATION_REPORT_BLIND) {
            index = buf.readUnsignedByte();
        } else {
            index = buf.readUnsignedShort();
        }
        boolean fragmented = BitUtil.check(attribute, 13);
        int packetCount = fragmented ? buf.readUnsignedShort() : 1;
        int packetIndex = fragmented ? buf.readUnsignedShort() : 1;

        DeviceSession deviceSession = getDeviceSession(channel, remoteAddress, decodeId(id));
        if (deviceSession == null) {
            return null;
        }

        if (type != MSG_LOCATION_REPORT_2 && type != MSG_LOCATION_REPORT_BLIND && (attribute & 0xfc00) != 0) {
            LOGGER.warn("Huabao [{}] unparsed header attribute {} in message {}: {}",
                    deviceSession.getUniqueId(), String.format("0x%04x", attribute), String.format("0x%04x", type),
                    hex(buf, 0, buf.writerIndex()));
        }

        if (!deviceSession.contains(DeviceSession.KEY_TIMEZONE)) {
            deviceSession.set(DeviceSession.KEY_TIMEZONE, getTimeZone(deviceSession.getDeviceId(), "GMT+8"));
        }

        if (type == MSG_VIDEO_LIST_RESPONSE) {
            if (fragmented) {
                if (packetCount <= 0 || packetCount > 1024 || packetIndex <= 0 || packetIndex > packetCount
                        || bodyLength > buf.readableBytes() - 2) {
                    return null;
                }
                byte[][] parts = deviceSession.get("videoListParts");
                if (parts == null || parts.length != packetCount) {
                    parts = new byte[packetCount][];
                    deviceSession.set("videoListParts", parts);
                }
                parts[packetIndex - 1] = ByteBufUtil.getBytes(buf, buf.readerIndex(), bodyLength);
                sendGeneralResponse(channel, remoteAddress, id, type, index);
                for (byte[] part : parts) {
                    if (part == null) {
                        return null;
                    }
                }
                deviceSession.set("videoListParts", null);
                ByteBuf combined = Unpooled.buffer();
                for (byte[] part : parts) {
                    combined.writeBytes(part);
                }
                try {
                    return decodeVideoList(deviceSession, combined);
                } finally {
                    combined.release();
                }
            } else {
                Position position = decodeVideoList(
                        deviceSession, buf.readSlice(Math.min(bodyLength, Math.max(0, buf.readableBytes() - 2))));
                sendGeneralResponse(channel, remoteAddress, id, type, index);
                return position;
            }
        }

        if (type == MSG_TERMINAL_REGISTER) {

            if (buf.readableBytes() > 2) {
                LOGGER.warn("Huabao [{}] unparsed register 0x0100 body: {}",
                        deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
            }

            if (channel != null) {
                ByteBuf response = Unpooled.buffer();
                response.writeShort(index);
                response.writeByte(RESULT_SUCCESS);
                response.writeBytes(decodeId(id).getBytes(StandardCharsets.US_ASCII));
                channel.writeAndFlush(new NetworkMessage(
                        formatMessage(delimiter, MSG_TERMINAL_REGISTER_RESPONSE, id, false, response), remoteAddress));
            }

        } else if (type == MSG_TERMINAL_GENERAL_RESPONSE && buf.readableBytes() >= 5 + 2 && isVideoResponse(
                buf.getUnsignedShort(buf.readerIndex() + 2))) {

            buf.readUnsignedShort(); // response serial number
            int responseType = buf.readUnsignedShort();
            int result = buf.readUnsignedByte();

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());
            getLastLocation(position, null);
            String commandType = String.format("0x%04X", responseType);
            position.set(
                    Position.KEY_RESULT,
                    result == RESULT_SUCCESS ? commandType + " accepted" : commandType + " rejected: " + result);
            return position;

        } else if (type == MSG_VIDEO_UPLOAD_COMPLETE) {

            buf.readUnsignedShort(); // response serial number
            int result = buf.readUnsignedByte();

            sendGeneralResponse(channel, remoteAddress, id, type, index);

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());
            getLastLocation(position, null);
            position.set(
                    Position.KEY_RESULT,
                    result == 0 ? "0x9206 upload completed" : "0x9206 upload failed: " + result);
            return position;

        } else if (type == MSG_REPORT_TEXT_MESSAGE) {

            sendGeneralResponse(channel, remoteAddress, id, type, index);

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            getLastLocation(position, null);

            buf.readUnsignedByte(); // encoding
            Charset charset = Charset.isSupported("GBK") ? Charset.forName("GBK") : StandardCharsets.US_ASCII;

            position.set(Position.KEY_RESULT, buf.readCharSequence(buf.readableBytes() - 2, charset).toString());

            return position;

        } else if (type == MSG_HEARTBEAT) {

            sendGeneralResponse(channel, remoteAddress, id, type, index);

            if (buf.readableBytes() >= 3 + 1) {
                Position position = new Position(getProtocolName());
                position.setDeviceId(deviceSession.getDeviceId());

                getLastLocation(position, null);

                position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                position.set(Position.KEY_RSSI, buf.readUnsignedByte());
                position.set(Position.KEY_STATUS, buf.readUnsignedByte());

                if (buf.readableBytes() > 2) {
                    LOGGER.warn("Huabao [{}] unparsed heartbeat 0x0002 trailing data: {}",
                            deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
                }

                return position;
            } else if (buf.readableBytes() > 2) {
                LOGGER.warn("Huabao [{}] unparsed heartbeat 0x0002 body: {}",
                        deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
            }

        } else if (type == MSG_TERMINAL_AUTH || type == MSG_HEARTBEAT_2 || type == MSG_PHOTO) {

            if (buf.readableBytes() > 2) {
                LOGGER.warn("Huabao [{}] unparsed message {} body: {}",
                        deviceSession.getUniqueId(), String.format("0x%04x", type),
                        hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
            }

            sendGeneralResponse(channel, remoteAddress, id, type, index);

        } else if (type == MSG_LOCATION_REPORT) {

            sendGeneralResponse(channel, remoteAddress, id, type, index);

            Position position = decodeLocation(deviceSession, buf);
            requestAlarmClip(channel, remoteAddress, id, deviceSession, position);
            return position;

        } else if (type == MSG_LOCATION_REPORT_2 || type == MSG_LOCATION_REPORT_BLIND) {

            if (BitUtil.check(attribute, 15)) {
                sendGeneralResponse2(channel, remoteAddress, id, type);
            }

            return decodeLocation2(deviceSession, buf, type);

        } else if (type == MSG_LOCATION_BATCH || type == MSG_LOCATION_BATCH_2) {

            sendGeneralResponse(channel, remoteAddress, id, type, index);

            return decodeLocationBatch(deviceSession, buf, type);

        } else if (type == MSG_TIME_SYNC_REQUEST) {

            if (channel != null) {
                Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
                ByteBuf response = Unpooled.buffer();
                response.writeShort(calendar.get(Calendar.YEAR));
                response.writeByte(calendar.get(Calendar.MONTH) + 1);
                response.writeByte(calendar.get(Calendar.DAY_OF_MONTH));
                response.writeByte(calendar.get(Calendar.HOUR_OF_DAY));
                response.writeByte(calendar.get(Calendar.MINUTE));
                response.writeByte(calendar.get(Calendar.SECOND));
                channel.writeAndFlush(new NetworkMessage(
                        formatMessage(delimiter, MSG_TERMINAL_REGISTER_RESPONSE, id, false, response), remoteAddress));
            }

        } else if (type == MSG_ACCELERATION) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            getLastLocation(position, null);

            StringBuilder data = new StringBuilder("[");
            while (buf.readableBytes() > 2) {
                buf.skipBytes(6); // time
                if (data.length() > 1) {
                    data.append(",");
                }
                data.append("[");
                data.append(readSignedWord(buf));
                data.append(",");
                data.append(readSignedWord(buf));
                data.append(",");
                data.append(readSignedWord(buf));
                data.append("]");
            }
            data.append("]");

            position.set(Position.KEY_G_SENSOR, data.toString());

            return position;

        } else if (type == MSG_TRANSPARENT) {

            sendGeneralResponse(channel, remoteAddress, id, type, index);

            return decodeTransparent(deviceSession, buf);

        } else if (type == MSG_COMMAND_RESPONSE) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            getLastLocation(position, null);

            String result = buf.readCharSequence(buf.readInt(), StandardCharsets.US_ASCII).toString();
            position.set(Position.KEY_RESULT, result);

            return position;

        } else if (type == MSG_DRIVER_IDENTITY) {

            int startIndex = buf.readerIndex();
            int messageBodyLength = Math.max(0, buf.readableBytes() - 2);
            try {
                Position position = new Position(getProtocolName());
                position.setDeviceId(deviceSession.getDeviceId());

                getLastLocation(position, null);

                position.set("cardStatus", buf.readUnsignedByte());

                position.setDeviceTime(readDate(buf, deviceSession.get(DeviceSession.KEY_TIMEZONE)));

                position.set("cardResult", buf.readUnsignedByte());
                position.set("driver", buf.readString(buf.readUnsignedByte(), StandardCharsets.US_ASCII));
                position.set("cardCode", buf.readString(20, StandardCharsets.US_ASCII).trim());
                position.set("cardAgency", buf.readString(buf.readUnsignedByte(), StandardCharsets.US_ASCII));
                position.set("cardValidity", ByteBufUtil.hexDump(buf.readSlice(4)));

                if (buf.readableBytes() > 2) {
                    LOGGER.warn("Huabao [{}] unparsed 0x0702 trailing data: {}",
                            deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
                }

                return position;
            } catch (RuntimeException e) {
                LOGGER.warn("Huabao [{}] unparsed 0x0702 driver identity ({}): {}",
                        deviceSession.getUniqueId(), e.getMessage(), hex(buf, startIndex, messageBodyLength));
                return null;
            }

        } else {

            LOGGER.warn("Huabao [{}] unparsed message {}: {}",
                    deviceSession.getUniqueId(), String.format("0x%04x", type),
                    hex(buf, buf.readerIndex(), buf.readableBytes() - 2));

        }

        return null;
    }

    private Position decodeResult(Channel channel, SocketAddress remoteAddress, String sentence) {
        DeviceSession deviceSession = getDeviceSession(channel, remoteAddress);
        if (deviceSession != null) {
            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());
            getLastLocation(position, null);
            position.set(Position.KEY_RESULT, sentence);
            return position;
        }
        return null;
    }

    private void decodeExtension(DeviceSession deviceSession, Position position, ByteBuf buf, int endIndex) {
        while (buf.readerIndex() < endIndex) {
            int type = buf.readUnsignedByte();
            int length = buf.readUnsignedByte();
            switch (type) {
                case 0x01 -> position.set(Position.KEY_ODOMETER, buf.readUnsignedInt() * 100L);
                case 0x02 -> position.set(Position.KEY_FUEL, buf.readUnsignedShort() * 0.1);
                case 0x03 -> position.set(Position.KEY_OBD_SPEED, buf.readUnsignedShort() * 0.1);
                case 0x56 -> {
                    buf.readUnsignedByte(); // power level
                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                }
                case 0x61 -> position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.01);
                case 0x69 -> position.set(Position.KEY_BATTERY, buf.readUnsignedShort() * 0.01);
                case 0x80 -> position.set(Position.KEY_OBD_SPEED, buf.readUnsignedByte());
                case 0x81 -> position.set(Position.KEY_RPM, buf.readUnsignedShort());
                case 0x82 -> position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.1);
                case 0x83 -> position.set(Position.KEY_ENGINE_LOAD, buf.readUnsignedByte());
                case 0x84 -> position.set(Position.KEY_COOLANT_TEMP, buf.readUnsignedByte() - 40);
                case 0x85 -> position.set(Position.KEY_FUEL_CONSUMPTION, buf.readUnsignedShort());
                case 0x86 -> position.set("intakeTemp", buf.readUnsignedByte() - 40);
                case 0x87 -> position.set("intakeFlow", buf.readUnsignedShort());
                case 0x88 -> position.set("intakePressure", buf.readUnsignedByte());
                case 0x89 -> position.set(Position.KEY_THROTTLE, buf.readUnsignedByte());
                case 0x8B -> {
                    position.set(Position.KEY_VIN, buf.readCharSequence(17, StandardCharsets.US_ASCII).toString());
                }
                case 0x8C -> position.set(Position.KEY_OBD_ODOMETER, buf.readUnsignedInt() * 100L);
                case 0x8D -> position.set(Position.KEY_ODOMETER_TRIP, buf.readUnsignedShort() * 1000L);
                case 0x8E -> position.set(Position.KEY_FUEL, buf.readUnsignedByte());
                case 0xA0 -> {
                    String codes = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
                    position.set(Position.KEY_DTCS, codes.replace(',', ' '));
                }
                case 0xCC -> {
                    position.set(Position.KEY_ICCID, buf.readCharSequence(20, StandardCharsets.US_ASCII).toString());
                }
                default -> {
                    LOGGER.warn("Huabao [{}] unparsed 0x80 extension {}: {}",
                            deviceSession.getUniqueId(), String.format("0x%02x", type),
                            hex(buf, buf.readerIndex(), length));
                    buf.skipBytes(length);
                }
            }
        }
    }

    private void decodeCoordinates(Position position, DeviceSession deviceSession, ByteBuf buf) {

        int status = buf.readInt();

        String model = getDeviceModel(deviceSession);

        position.set(Position.KEY_IGNITION, BitUtil.check(status, 0));
        if ("G1C Pro".equals(model)) {
            position.set(Position.KEY_MOTION, BitUtil.check(status, 4));
        }
        position.set(Position.KEY_BLOCKED, BitUtil.check(status, 10));
        if ("MV810G".equals(model) || "MV710G".equals(model)) {
            position.set(Position.KEY_DOOR, BitUtil.check(status, 16));
        }
        position.set(Position.KEY_CHARGE, BitUtil.check(status, 26));

        position.setValid(BitUtil.check(status, 1));

        double lat = buf.readUnsignedInt() * 0.000001;
        double lon = buf.readUnsignedInt() * 0.000001;

        if (BitUtil.check(status, 2)) {
            position.setLatitude(-lat);
        } else {
            position.setLatitude(lat);
        }

        if (BitUtil.check(status, 3)) {
            position.setLongitude(-lon);
        } else {
            position.setLongitude(lon);
        }
    }

    private double decodeCustomDouble(ByteBuf buf) {
        int b1 = buf.readByte();
        int b2 = buf.readUnsignedByte();
        int sign = b1 != 0 ? b1 / Math.abs(b1) : 1;
        return sign * (Math.abs(b1) + b2 / 255.0);
    }

    private Position decodeLocation(DeviceSession deviceSession, ByteBuf buf) {

        Position position = new Position(getProtocolName());
        position.setDeviceId(deviceSession.getDeviceId());

        String model = getDeviceModel(deviceSession);

        decodeAlarm(deviceSession, position, model, buf.readUnsignedInt());

        decodeCoordinates(position, deviceSession, buf);

        position.setAltitude(buf.readShort());
        position.setSpeed(UnitsConverter.knotsFromKph(buf.readUnsignedShort() * 0.1));
        position.setCourse(buf.readUnsignedShort());
        position.setTime(readDate(buf, deviceSession.get(DeviceSession.KEY_TIMEZONE)));

        if (buf.readableBytes() == 20) {

            LOGGER.warn("Huabao [{}] location 20-byte fixed extension branch: {}",
                    deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), 18));

            buf.skipBytes(4); // remaining battery and mileage
            position.set(Position.KEY_ODOMETER, buf.readUnsignedInt() * 1000);
            position.set(Position.KEY_BATTERY, buf.readUnsignedShort() * 0.1);
            buf.readUnsignedInt(); // area id
            position.set(Position.KEY_RSSI, buf.readUnsignedByte());
            buf.skipBytes(3); // reserved

            return position;

        }
        Network network = new Network();

        while (buf.readableBytes() > 2) {

            int subtype = buf.readUnsignedByte();
            int length = buf.readUnsignedByte();
            int valueIndex = buf.readerIndex();
            int endIndex = valueIndex + length;
            String stringValue;
            int event;
            switch (subtype) {
                case 0x01:
                    position.set(Position.KEY_ODOMETER, buf.readUnsignedInt() * 100);
                    break;
                case 0x03:
                    // speed from the vehicle's recorder, 0.1 km/h (0 on a camera with no wired speed source)
                    position.set(Position.KEY_OBD_SPEED, buf.readUnsignedShort() * 0.1);
                    break;
                case 0x02:
                    int fuel = buf.readUnsignedShort();
                    if (BitUtil.check(fuel, 15)) {
                        position.set(Position.KEY_FUEL, BitUtil.to(fuel, 15));
                    } else {
                        position.set(Position.KEY_FUEL, fuel / 10.0);
                    }
                    break;
                case 0x06:
                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                    break;
                case 0x0B:
                    position.set("lockCommand", buf.readUnsignedByte());
                    if (length >= 5 && length <= 6) {
                        position.set("lockCard", buf.readUnsignedInt());
                    } else if (length >= 7) {
                        position.set("lockPassword", buf.readCharSequence(6, StandardCharsets.US_ASCII).toString());
                    }
                    if (length % 2 == 0) {
                        position.set("unlockResult", buf.readUnsignedByte());
                    }
                    break;
                case 0x14:
                    position.set("videoAlarm", buf.readUnsignedInt());
                    break;
                case 0x15:
                    position.set("videoSignalLoss", buf.readUnsignedInt());
                    break;
                case 0x16:
                    position.set("videoSignalOcclusion", buf.readUnsignedInt());
                    break;
                case 0x17:
                    position.set("storageFault", buf.readUnsignedShort());
                    break;
                case 0x25:
                    position.set(Position.KEY_INPUT, buf.readUnsignedInt());
                    break;
                case 0xA4:
                case 0xA5:
                case 0xA8:
                    decodeVendorAlarm(position, buf, length, subtype);
                    break;
                case 0x2B:
                case 0xA7:
                    position.set(Position.PREFIX_ADC + 1, buf.readUnsignedShort() / 100.0);
                    position.set(Position.PREFIX_ADC + 2, buf.readUnsignedShort() / 100.0);
                    break;
                case 0x30:
                    position.set(Position.KEY_RSSI, buf.readUnsignedByte());
                    break;
                case 0x31:
                    position.set(Position.KEY_SATELLITES, buf.readUnsignedByte());
                    break;
                case 0x33:
                    if (length == 1) {
                        position.set("mode", buf.readUnsignedByte());
                    } else {
                        stringValue = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
                        if (stringValue.startsWith("*M00")) {
                            String lockStatus = stringValue.substring(8, 8 + 7);
                            position.set(Position.KEY_BATTERY, Integer.parseInt(lockStatus.substring(2, 5)) * 0.01);
                        } else {
                            LOGGER.warn("Huabao [{}] unparsed location extension 0x33: {}",
                                    deviceSession.getUniqueId(), hex(buf, valueIndex, length));
                        }
                    }
                    break;
                case 0x51:
                    if (length == 2 || length == 16) {
                        for (int i = 1; i <= length / 2; i++) {
                            int value = buf.readUnsignedShort();
                            if (value != 0xffff) {
                                if (BitUtil.check(value, 15)) {
                                    position.set(Position.PREFIX_TEMP + i, -BitUtil.to(value, 15) / 10.0);
                                } else {
                                    position.set(Position.PREFIX_TEMP + i, value / 10.0);
                                }
                            }
                        }
                    } else {
                        LOGGER.warn("Huabao [{}] unparsed location extension 0x51: {}",
                                deviceSession.getUniqueId(), hex(buf, valueIndex, length));
                    }
                    break;
                case 0x56:
                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte() * 10);
                    buf.readUnsignedByte(); // reserved
                    break;
                case 0x57:
                    int alarm = buf.readUnsignedShort();
                    position.addAlarm(BitUtil.check(alarm, 8) ? Position.ALARM_ACCELERATION : null);
                    position.addAlarm(BitUtil.check(alarm, 9) ? Position.ALARM_BRAKING : null);
                    position.addAlarm(BitUtil.check(alarm, 10) ? Position.ALARM_CORNERING : null);
                    buf.readUnsignedShort(); // external switch state
                    long alarm2 = buf.readUnsignedInt();
                    if ("MV810G".equals(model) || "MV710G".equals(model)) {
                        position.addAlarm(BitUtil.check(alarm2, 16) ? Position.ALARM_DOOR : null);
                    }
                    break;
                case 0x60:
                    event = buf.readUnsignedShort();
                    position.set(Position.KEY_EVENT, event);
                    if (event >= 0x0061 && event <= 0x0066) {
                        buf.skipBytes(6); // lock id
                        stringValue = buf.readCharSequence(8, StandardCharsets.US_ASCII).toString();
                        position.set(Position.KEY_DRIVER_UNIQUE_ID, stringValue);
                    }
                    break;
                case 0x63:
                    for (int i = 1; i <= length / 11; i++) {
                        position.set("lock" + i + "Id", ByteBufUtil.hexDump(buf.readSlice(6)));
                        position.set("lock" + i + "Battery", buf.readUnsignedShort() * 0.001);
                        position.set("lock" + i + "Seal", buf.readUnsignedByte() == 0x31);
                        buf.readUnsignedByte(); // physical state
                        buf.readUnsignedByte(); // rssi
                    }
                    break;
                case 0x64:
                    decodeActiveSafety(position, buf, true);
                    break;
                case 0x65:
                    decodeActiveSafety(position, buf, false);
                    break;
                case 0x67:
                    stringValue = buf.readCharSequence(8, StandardCharsets.US_ASCII).toString();
                    position.set("password", stringValue);
                    break;
                case 0x70:
                    buf.readUnsignedInt(); // alarm serial number
                    buf.readUnsignedByte(); // alarm status
                    int behaviorAlarm = buf.readUnsignedByte();
                    switch (behaviorAlarm) {
                        case 0x01 -> position.addAlarm(Position.ALARM_ACCELERATION);
                        case 0x02 -> position.addAlarm(Position.ALARM_BRAKING);
                        case 0x03 -> position.addAlarm(Position.ALARM_CORNERING);
                        case 0x16 -> position.addAlarm(Position.ALARM_ACCIDENT);
                        default -> LOGGER.warn("Huabao [{}] unparsed 0x70 alarm {}: {}",
                                deviceSession.getUniqueId(), String.format("0x%02x", behaviorAlarm),
                                hex(buf, valueIndex, length));
                    }
                    break;
                case 0x68:
                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedShort() * 0.01);
                    break;
                case 0x69:
                    position.set(Position.KEY_BATTERY, buf.readUnsignedShort() * 0.01);
                    break;
                case 0x77:
                    while (buf.readerIndex() < endIndex) {
                        int tireIndex = buf.readUnsignedByte();
                        position.set("tire" + tireIndex + "SensorId", ByteBufUtil.hexDump(buf.readSlice(3)));
                        position.set("tire" + tireIndex + "Pressure", BitUtil.to(buf.readUnsignedShort(), 10) / 40.0);
                        position.set("tire" + tireIndex + "Temp", buf.readUnsignedByte() - 50);
                        position.set("tire" + tireIndex + "Status", buf.readUnsignedByte());
                    }
                    break;
                case 0x80:
                    buf.readUnsignedByte(); // content
                    endIndex = buf.writerIndex() - 2;
                    decodeExtension(deviceSession, position, buf, endIndex);
                    break;
                case 0x82:
                    position.set(Position.KEY_POWER, buf.readUnsignedShort() / 10.0);
                    break;
                case 0x91:
                    position.set(Position.KEY_BATTERY, buf.readUnsignedShort() * 0.1);
                    position.set(Position.KEY_RPM, buf.readUnsignedShort());
                    position.set(Position.KEY_OBD_SPEED, buf.readUnsignedByte());
                    position.set(Position.KEY_THROTTLE, buf.readUnsignedByte() * 100 / 255);
                    position.set(Position.KEY_ENGINE_LOAD, buf.readUnsignedByte() * 100 / 255);
                    position.set(Position.KEY_COOLANT_TEMP, buf.readUnsignedByte() - 40);
                    buf.readUnsignedShort();
                    position.set(Position.KEY_FUEL_CONSUMPTION, buf.readUnsignedShort() * 0.01);
                    buf.readUnsignedShort();
                    buf.readUnsignedInt();
                    buf.readUnsignedShort();
                    position.set(Position.KEY_FUEL_USED, buf.readUnsignedShort() * 0.01);
                    break;
                case 0x94:
                    if (length > 0) {
                        stringValue = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
                        position.set(Position.KEY_VIN, stringValue);
                    }
                    break;
                case 0xAC:
                    position.set(Position.KEY_ODOMETER, buf.readUnsignedInt());
                    break;
                case 0xBC:
                    stringValue = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
                    position.set("driver", stringValue.trim());
                    break;
                case 0xBD:
                    stringValue = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
                    position.set(Position.KEY_DRIVER_UNIQUE_ID, stringValue);
                    break;
                case 0xD0:
                    long userStatus = buf.readUnsignedInt();
                    if (BitUtil.check(userStatus, 3)) {
                        position.addAlarm(Position.ALARM_VIBRATION);
                    }
                    break;
                case 0xD3:
                    position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.1);
                    break;
                case 0xD4:
                case 0xE1:
                case 0xE9:
                    if (length == 1) {
                        int batteryLevel = buf.readUnsignedByte();
                        if (batteryLevel == 0xff) {
                            position.set(Position.KEY_CHARGE, true);
                        } else {
                            position.set(Position.KEY_BATTERY_LEVEL, batteryLevel);
                        }
                    } else {
                        position.set(Position.KEY_DRIVER_UNIQUE_ID, String.valueOf(buf.readUnsignedInt()));
                    }
                    break;
                case 0xD5:
                    if (length == 2) {
                        position.set(Position.KEY_BATTERY, buf.readUnsignedShort() * 0.01);
                    } else {
                        int count = buf.readUnsignedByte();
                        for (int i = 1; i <= count; i++) {
                            position.set("lock" + i + "Id", ByteBufUtil.hexDump(buf.readSlice(5)));
                            position.set("lock" + i + "Card", ByteBufUtil.hexDump(buf.readSlice(5)));
                            position.set("lock" + i + "Battery", buf.readUnsignedByte());
                            int status = buf.readUnsignedShort();
                            position.set("lock" + i + "Locked", !BitUtil.check(status, 5));
                        }
                    }
                    break;
                case 0xDA:
                    buf.readUnsignedShort(); // string cut count
                    int deviceStatus = buf.readUnsignedByte();
                    position.set("string", BitUtil.check(deviceStatus, 0));
                    position.set(Position.KEY_MOTION, BitUtil.check(deviceStatus, 2));
                    position.set("cover", BitUtil.check(deviceStatus, 3));
                    break;
                case 0xE2:
                    if (!"DT800".equals(model)) {
                        position.set(Position.KEY_FUEL, buf.readUnsignedInt() * 0.1);
                    }
                    break;
                case 0xE3:
                    buf.readUnsignedByte(); // reserved
                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                    position.set(Position.KEY_BATTERY, buf.readUnsignedShort() / 100.0);
                    break;
                case 0xE4:
                    if (buf.readUnsignedByte() == 0) {
                        position.set(Position.KEY_CHARGE, true);
                    }
                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                    break;
                case 0xE6:
                    String header = buf.getCharSequence(buf.readerIndex(), 7, StandardCharsets.UTF_8).toString();
                    if (header.equals("$OBD-RT")) {
                        String data = buf.readCharSequence(length, StandardCharsets.UTF_8).toString();
                        decodeObdRt(position, data);
                    } else {
                        while (buf.readerIndex() < endIndex) {
                            int sensorIndex = buf.readUnsignedByte();
                            buf.skipBytes(6); // mac
                            position.set(Position.PREFIX_TEMP + sensorIndex, decodeCustomDouble(buf));
                            position.set("humidity" + sensorIndex, decodeCustomDouble(buf));
                        }
                    }
                    break;
                case 0xE8:
                    position.set("lockStatus", buf.readUnsignedMedium());
                    break;
                case 0xEA:
                    if (length > 2) {
                        buf.readUnsignedByte(); // extended info type
                        while (buf.readerIndex() < endIndex) {
                            int extendedType = buf.readUnsignedByte();
                            int extendedLength = buf.readUnsignedByte();
                            int extendedEndIndex = buf.readerIndex() + extendedLength;
                            switch (extendedType) {
                                case 0x11:
                                    position.set("externalAlarms", buf.readUnsignedShort());
                                    position.set("alarmThresholdType", buf.readUnsignedByte());
                                    buf.readUnsignedInt(); // upper threshold
                                    buf.readUnsignedInt(); // current value
                                    buf.readUnsignedInt(); // lower threshold
                                    break;
                                case 0x13:
                                    position.set("externalIlluminance", buf.readUnsignedShort());
                                    break;
                                case 0x14:
                                    position.set("externalAirPressure", buf.readUnsignedShort());
                                    break;
                                case 0x15:
                                    position.set("externalHumidity", buf.readUnsignedShort() / 10.0);
                                    break;
                                case 0x16:
                                    position.set("externalTemp", buf.readUnsignedShort() / 10.0 - 50);
                                    break;
                                default:
                                    LOGGER.warn("Huabao [{}] unparsed 0xea extension {}: {}",
                                            deviceSession.getUniqueId(), String.format("0x%02x", extendedType),
                                            hex(buf, buf.readerIndex(), extendedLength));
                                    break;
                            }
                            buf.readerIndex(extendedEndIndex);
                        }
                    } else {
                        LOGGER.warn("Huabao [{}] unparsed location extension 0xea: {}",
                                deviceSession.getUniqueId(), hex(buf, valueIndex, length));
                    }
                    break;
                case 0xEB:
                    if (buf.getUnsignedShort(buf.readerIndex()) > 200 && (length - 3) % 5 == 0) {
                        int mcc = buf.readUnsignedShort();
                        int mnc = buf.readUnsignedByte();
                        while (buf.readerIndex() < endIndex) {
                            network.addCellTower(CellTower.from(
                                    mcc, mnc, buf.readUnsignedShort(), buf.readUnsignedShort(),
                                    buf.readUnsignedByte()));
                        }
                    } else if (BufferUtil.isPrintable(buf, length)) {
                        position.set("timezone", buf.readString(length, StandardCharsets.UTF_8));
                    } else {
                        while (buf.readerIndex() < endIndex) {
                            int extendedLength = buf.readUnsignedShort();
                            int extendedEndIndex = buf.readerIndex() + extendedLength;
                            int extendedType = buf.readUnsignedShort();
                            switch (extendedType) {
                                case 0x0001:
                                    position.set("fuel1", buf.readUnsignedShort() * 0.1);
                                    buf.readUnsignedByte(); // unused
                                    break;
                                case 0x0023:
                                    position.set("fuel2", Double.parseDouble(
                                            buf.readCharSequence(6, StandardCharsets.US_ASCII).toString()));
                                    break;
                                case 0x002D:
                                    position.set(Position.KEY_BATTERY, buf.readUnsignedShort() / 1000.0);
                                    break;
                                case 0x00B2:
                                    position.set(Position.KEY_ICCID, ByteBufUtil.hexDump(
                                            buf.readSlice(10)).replaceAll("f", ""));
                                    break;
                                case 0x00B9:
                                    buf.readUnsignedByte(); // count
                                    String[] wifi = buf.readCharSequence(
                                            extendedLength - 3, StandardCharsets.US_ASCII).toString().split(",");
                                    for (int i = 0; i < wifi.length / 2; i++) {
                                        network.addWifiAccessPoint(
                                                WifiAccessPoint.from(wifi[i * 2], Integer.parseInt(wifi[i * 2 + 1])));
                                    }
                                    break;
                                case 0x00C6:
                                    int batteryAlarm = buf.readUnsignedByte();
                                    if (batteryAlarm == 0x03 || batteryAlarm == 0x04) {
                                        position.set(Position.KEY_ALARM, Position.ALARM_LOW_BATTERY);
                                    }
                                    position.set("batteryAlarm", batteryAlarm);
                                    break;
                                case 0x00CE:
                                    position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.01);
                                    break;
                                case 0x00D8:
                                    network.addCellTower(CellTower.from(
                                            buf.readUnsignedShort(), buf.readUnsignedByte(),
                                            buf.readUnsignedShort(), buf.readUnsignedInt()));
                                    break;
                                case 0x00A8:
                                case 0x00E1:
                                    position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                                    break;
                                default:
                                    LOGGER.warn("Huabao [{}] unparsed 0xeb extension {}: {}",
                                            deviceSession.getUniqueId(), String.format("0x%04x", extendedType),
                                            hex(buf, buf.readerIndex(), extendedEndIndex - buf.readerIndex()));
                                    break;
                            }
                            buf.readerIndex(extendedEndIndex);
                        }
                    }
                    break;
                case 0xED:
                    stringValue = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
                    position.set(Position.KEY_CARD, stringValue.trim());
                    break;
                case 0xEE:
                    position.set(Position.KEY_RSSI, buf.readUnsignedByte());
                    position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.001);
                    position.set(Position.KEY_BATTERY, buf.readUnsignedShort() * 0.001);
                    position.set(Position.KEY_SATELLITES, buf.readUnsignedByte());
                    break;
                case 0xF1:
                    position.set(Position.KEY_POWER, buf.readUnsignedInt() * 0.001);
                    break;
                case 0xF3:
                    while (buf.readerIndex() < endIndex) {
                        int extendedType = buf.readUnsignedShort();
                        int extendedLength = buf.readUnsignedByte();
                        switch (extendedType) {
                            case 0x0002 -> position.set(Position.KEY_OBD_SPEED, buf.readUnsignedShort() * 0.1);
                            case 0x0003 -> position.set(Position.KEY_RPM, buf.readUnsignedShort());
                            case 0x0004 -> position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.001);
                            case 0x0005 -> position.set(Position.KEY_OBD_ODOMETER, buf.readUnsignedInt() * 100);
                            case 0x0007 -> position.set(Position.KEY_FUEL_CONSUMPTION, buf.readUnsignedShort() * 0.1);
                            case 0x0008 -> position.set(Position.KEY_ENGINE_LOAD, buf.readUnsignedShort() * 0.1);
                            case 0x0009 -> position.set(Position.KEY_COOLANT_TEMP, buf.readUnsignedShort() - 40);
                            case 0x000B -> position.set("intakePressure", buf.readUnsignedShort());
                            case 0x000C -> position.set("intakeTemp", buf.readUnsignedShort() - 40);
                            case 0x000D -> position.set("intakeFlow", buf.readUnsignedShort());
                            case 0x000E -> position.set(Position.KEY_THROTTLE, buf.readUnsignedShort() * 100 / 255);
                            case 0x0050 -> position.set(Position.KEY_VIN, BufferUtil.readString(buf, 17));
                            case 0x0051 -> {
                                if (extendedLength > 0) {
                                    position.set("cvn", ByteBufUtil.hexDump(buf.readSlice(extendedLength)));
                                }
                            }
                            case 0x0052 -> {
                                if (extendedLength > 0) {
                                    position.set("calid", BufferUtil.readString(buf, extendedLength));
                                }
                            }
                            case 0x0100 -> position.set(Position.KEY_ODOMETER_TRIP, buf.readUnsignedShort() * 0.1);
                            case 0x0102 -> position.set("tripFuel", buf.readUnsignedShort() * 0.1);
                            case 0x0112 -> position.set("hardAccelerationCount", buf.readUnsignedShort());
                            case 0x0113 -> position.set("hardDecelerationCount", buf.readUnsignedShort());
                            case 0x0114 -> position.set("hardCorneringCount", buf.readUnsignedShort());
                            default -> {
                                LOGGER.warn("Huabao [{}] unparsed 0xf3 extension {}: {}",
                                        deviceSession.getUniqueId(), String.format("0x%04x", extendedType),
                                        hex(buf, buf.readerIndex(), extendedLength));
                                buf.skipBytes(extendedLength);
                            }
                        }
                    }
                    break;
                case 0xF4:
                    while (buf.readerIndex() < endIndex) {
                        String mac = ByteBufUtil.hexDump(buf.readSlice(6)).replaceAll("(..)", "$1:");
                        network.addWifiAccessPoint(WifiAccessPoint.from(
                                mac.substring(0, mac.length() - 1), buf.readByte()));
                    }
                    break;
                case 0xF5:
                    if (length == 2) {
                        position.set("illuminance", buf.readUnsignedShort());
                    } else {
                        LOGGER.warn("Huabao [{}] unparsed location extension 0xf5: {}",
                                deviceSession.getUniqueId(), hex(buf, valueIndex, length));
                    }
                    break;
                case 0xF6:
                    if (length == 2) {
                        position.set("airPressure", buf.readUnsignedShort());
                    } else {
                        event = buf.readUnsignedByte();
                        position.set(Position.KEY_EVENT, event);
                        if (event == 2) {
                            position.set(Position.KEY_MOTION, true);
                        }
                        int fieldMask = buf.readUnsignedByte();
                        if (BitUtil.check(fieldMask, 0)) {
                            position.set("lightSensor", buf.readUnsignedShort());
                        }
                        if (BitUtil.check(fieldMask, 1)) {
                            position.set(Position.PREFIX_TEMP + 1, buf.readShort() * 0.1);
                        }
                        if (BitUtil.check(fieldMask, 2)) {
                            position.set(Position.KEY_HUMIDITY, buf.readShort() * 0.1);
                        }
                    }
                    break;
                case 0xF7:
                    if (length == 2) {
                        position.set(Position.KEY_HUMIDITY, buf.readUnsignedShort() / 10.0);
                    } else {
                        position.set(Position.KEY_BATTERY, buf.readUnsignedInt() * 0.001);
                        if (length >= 5) {
                            short batteryStatus = buf.readUnsignedByte();
                            if (batteryStatus == 2 || batteryStatus == 3) {
                                position.set(Position.KEY_CHARGE, true);
                            }
                        }
                        if (length >= 6) {
                            position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                        }
                    }
                    break;
                case 0xF8:
                    position.set(Position.PREFIX_TEMP + 2, buf.readUnsignedShort() / 10.0 - 50);
                    break;
                case 0xFB:
                    position.set("container", buf.readCharSequence(length, StandardCharsets.US_ASCII).toString());
                    break;
                case 0xFC:
                    position.set(Position.KEY_GEOFENCE, buf.readUnsignedByte());
                    break;
                case 0xFE:
                    if (length == 1) {
                        position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                    } else if (length == 2) {
                        position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.1);
                    } else if (length == 4) {
                        position.set(Position.KEY_ODOMETER, buf.readUnsignedInt());
                    } else {
                        int mark = buf.readUnsignedByte();
                        if (mark == 0x7C) {
                            while (buf.readerIndex() < endIndex) {
                                int extendedType = buf.readUnsignedByte();
                                int extendedLength = buf.readUnsignedByte();
                                if (extendedType == 0x01) {
                                    long alarms = buf.readUnsignedInt();
                                    if (BitUtil.check(alarms, 0)) {
                                        position.addAlarm(Position.ALARM_ACCELERATION);
                                    }
                                    if (BitUtil.check(alarms, 1)) {
                                        position.addAlarm(Position.ALARM_BRAKING);
                                    }
                                    if (BitUtil.check(alarms, 2)) {
                                        position.addAlarm(Position.ALARM_CORNERING);
                                    }
                                    if (BitUtil.check(alarms, 3)) {
                                        position.addAlarm(Position.ALARM_ACCIDENT);
                                    }
                                    if (BitUtil.check(alarms, 4)) {
                                        position.addAlarm(Position.ALARM_TAMPERING);
                                    }
                                } else {
                                    LOGGER.warn("Huabao [{}] unparsed 0xfe extension {}: {}",
                                            deviceSession.getUniqueId(), String.format("0x%02x", extendedType),
                                            hex(buf, buf.readerIndex(), extendedLength));
                                    buf.skipBytes(extendedLength);
                                }
                            }
                        } else {
                            LOGGER.warn("Huabao [{}] unparsed location extension 0xfe: {}",
                                    deviceSession.getUniqueId(), hex(buf, valueIndex, length));
                        }
                        position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                    }
                    break;
                default:
                    LOGGER.warn("Huabao [{}] unparsed location extension {}: {}",
                            deviceSession.getUniqueId(), String.format("0x%02x", subtype),
                            hex(buf, valueIndex, length));
                    break;
            }
            buf.readerIndex(endIndex);
        }

        if (network.getCellTowers() != null || network.getWifiAccessPoints() != null) {
            position.setNetwork(network);
        }
        return position;
    }

    private Position decodeLocation2(DeviceSession deviceSession, ByteBuf buf, int type) {

        Position position = new Position(getProtocolName());
        position.setDeviceId(deviceSession.getDeviceId());

        Jt600ProtocolDecoder.decodeBinaryLocation(buf, position);
        position.setValid(type != MSG_LOCATION_REPORT_BLIND);

        position.set(Position.KEY_RSSI, buf.readUnsignedByte());
        position.set(Position.KEY_SATELLITES, buf.readUnsignedByte());
        position.set(Position.KEY_ODOMETER, buf.readUnsignedInt() * 1000L);

        int battery = buf.readUnsignedByte();
        if (battery <= 100) {
            position.set(Position.KEY_BATTERY_LEVEL, battery);
        } else if (battery == 0xAA || battery == 0xAB) {
            position.set(Position.KEY_CHARGE, true);
        }

        long cid = buf.readUnsignedInt();
        int lac = buf.readUnsignedShort();
        if (cid > 0 && lac > 0) {
            position.setNetwork(new Network(CellTower.fromCidLac(getConfig(), cid, lac)));
        }

        int product = buf.readUnsignedByte();
        int status = buf.readUnsignedShort();
        int alarm = buf.readUnsignedShort();

        if (product == 1 || product == 2) {
            if (BitUtil.check(alarm, 0)) {
                position.addAlarm(Position.ALARM_LOW_POWER);
            }
        } else if (product == 3) {
            position.set(Position.KEY_BLOCKED, BitUtil.check(status, 5));
            if (BitUtil.check(alarm, 0)) {
                position.addAlarm(Position.ALARM_OVERSPEED);
            }
            if (BitUtil.check(alarm, 1)) {
                position.addAlarm(Position.ALARM_LOW_POWER);
            }
            if (BitUtil.check(alarm, 2)) {
                position.addAlarm(Position.ALARM_VIBRATION);
            }
            if (BitUtil.check(alarm, 3)) {
                position.addAlarm(Position.ALARM_LOW_BATTERY);
            }
            if (BitUtil.check(alarm, 5)) {
                position.addAlarm(Position.ALARM_GEOFENCE_ENTER);
            }
            if (BitUtil.check(alarm, 6)) {
                position.addAlarm(Position.ALARM_GEOFENCE_EXIT);
            }
        }

        position.set(Position.KEY_STATUS, status);

        while (buf.readableBytes() > 2) {
            int id = buf.readUnsignedByte();
            int length = buf.readUnsignedByte();
            switch (id) {
                case 0x02:
                    position.setAltitude(buf.readShort());
                    break;
                case 0x10:
                    position.set("wakeSource", buf.readUnsignedByte());
                    break;
                case 0x0A:
                    if (length == 3) {
                        buf.readUnsignedShort(); // mcc
                        buf.readUnsignedByte(); // mnc
                    } else {
                        LOGGER.warn("Huabao [{}] unparsed location2 extension 0x0a: {}",
                                deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), length));
                        buf.skipBytes(length);
                    }
                    break;
                case 0x0B:
                    position.set("lockCommand", buf.readUnsignedByte());
                    if (length >= 5 && length <= 6) {
                        position.set("lockCard", buf.readUnsignedInt());
                    } else if (length >= 7) {
                        position.set("lockPassword", buf.readCharSequence(6, StandardCharsets.US_ASCII).toString());
                    }
                    if (length % 2 == 0) {
                        position.set("unlockResult", buf.readUnsignedByte());
                    }
                    break;
                case 0x0C:
                    int x = buf.readUnsignedShort();
                    if (x > 0x8000) {
                        x -= 0x10000;
                    }
                    int y = buf.readUnsignedShort();
                    if (y > 0x8000) {
                        y -= 0x10000;
                    }
                    int z = buf.readUnsignedShort();
                    if (z > 0x8000) {
                        z -= 0x10000;
                    }
                    position.set("tilt", String.format("[%d,%d,%d]", x, y, z));
                    break;
                case 0xFC:
                    position.set(Position.KEY_GEOFENCE, buf.readUnsignedByte());
                    break;
                default:
                    LOGGER.warn("Huabao [{}] unparsed location2 extension {}: {}",
                            deviceSession.getUniqueId(), String.format("0x%02x", id),
                            hex(buf, buf.readerIndex(), length));
                    buf.skipBytes(length);
                    break;
            }
        }

        return position;
    }

    private List<Position> decodeLocationBatch(DeviceSession deviceSession, ByteBuf buf, int type) {

        List<Position> positions = new LinkedList<>();

        int locationType = 0;
        if (type == MSG_LOCATION_BATCH) {
            buf.readUnsignedShort(); // count
            locationType = buf.readUnsignedByte();
        }

        while (buf.readableBytes() > 2) {
            int length = type == MSG_LOCATION_BATCH_2 ? buf.readUnsignedByte() : buf.readUnsignedShort();
            ByteBuf fragment = buf.readSlice(length);
            Position position = decodeLocation(deviceSession, fragment);
            if (locationType > 0) {
                position.set(Position.KEY_ARCHIVE, true);
            }
            positions.add(position);
        }

        return positions;
    }

    private Position decodeTransparent(DeviceSession deviceSession, ByteBuf buf) {

        int type = buf.readUnsignedByte();

        if (type == 0x40) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            getLastLocation(position, null);
            String data = buf.readCharSequence(buf.readableBytes(), StandardCharsets.US_ASCII).toString().trim();
            if (data.startsWith("GTSL")) {
                String[] values = data.split("\\|");
                if (values.length > 4) {
                    position.set(Position.KEY_DRIVER_UNIQUE_ID, values[4]);
                }
            } else {
                position.set("data", data);
            }

            return position.getAttributes().isEmpty() ? null : position;

        } else if (type == 0x41) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            getLastLocation(position, null);

            String data = buf.readCharSequence(buf.readableBytes() - 2, StandardCharsets.US_ASCII).toString().trim();
            decodeObdRt(position, data);

            return position;

        } else if (type == 0xF0) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            Date time = readDate(buf, deviceSession.get(DeviceSession.KEY_TIMEZONE));

            if (buf.readUnsignedByte() > 0) {
                position.set(Position.KEY_ARCHIVE, true);
            }

            buf.readUnsignedByte(); // vehicle type

            int count;
            int subtype = buf.readUnsignedByte();
            switch (subtype) {
                case 0x01:
                    count = buf.readUnsignedByte();
                    for (int i = 0; i < count; i++) {
                        int id = buf.readUnsignedShort();
                        int length = buf.readUnsignedByte();
                        switch (id) {
                            case 0x0102, 0x0528, 0x0546 -> {
                                position.set(Position.KEY_ODOMETER, buf.readUnsignedInt() * 100);
                            }
                            case 0x0103 -> position.set(Position.KEY_FUEL, buf.readUnsignedInt() * 0.01);
                            case 0x0111 -> position.set("fuelTemp", buf.readUnsignedByte() - 40);
                            case 0x012E -> position.set("oilLevel", buf.readUnsignedShort() * 0.1);
                            case 0x052A -> position.set(Position.KEY_FUEL, buf.readUnsignedShort() * 0.01);
                            case 0x0105, 0x052C -> position.set(Position.KEY_FUEL_USED, buf.readUnsignedInt() * 0.01);
                            case 0x014A, 0x0537, 0x0538, 0x0539 -> {
                                position.set(Position.KEY_FUEL_CONSUMPTION, buf.readUnsignedShort() * 0.01);
                            }
                            case 0x052B -> position.set(Position.KEY_FUEL, buf.readUnsignedByte());
                            case 0x052D -> position.set(Position.KEY_COOLANT_TEMP, buf.readUnsignedByte() - 40);
                            case 0x052E -> position.set("airTemp", buf.readUnsignedByte() - 40);
                            case 0x0530 -> position.set(Position.KEY_POWER, buf.readUnsignedShort() * 0.001);
                            case 0x0535 -> position.set(Position.KEY_OBD_SPEED, buf.readUnsignedShort() * 0.1);
                            case 0x0536 -> position.set(Position.KEY_RPM, buf.readUnsignedShort());
                            case 0x053D -> position.set("intakePressure", buf.readUnsignedShort() * 0.1);
                            case 0x0544 -> position.set("liquidLevel", buf.readUnsignedByte());
                            case 0x0547, 0x0548 -> position.set(Position.KEY_THROTTLE, buf.readUnsignedByte());
                            default -> {
                                switch (length) {
                                    case 1 -> position.set(Position.PREFIX_IO + id, buf.readUnsignedByte());
                                    case 2 -> position.set(Position.PREFIX_IO + id, buf.readUnsignedShort());
                                    case 4 -> position.set(Position.PREFIX_IO + id, buf.readUnsignedInt());
                                    default -> {
                                        LOGGER.warn("Huabao [{}] unparsed transparent 0xf0/0x01 id {}: {}",
                                                deviceSession.getUniqueId(), String.format("0x%04x", id),
                                                hex(buf, buf.readerIndex(), length));
                                        buf.skipBytes(length);
                                    }
                                }
                            }
                        }
                    }
                    getLastLocation(position, time);
                    decodeCoordinates(position, deviceSession, buf);
                    position.setTime(time);
                    break;
                case 0x02:
                    List<String> codes = new LinkedList<>();
                    count = buf.readUnsignedShort();
                    for (int i = 0; i < count; i++) {
                        buf.readUnsignedInt(); // system id
                        int codeCount = buf.readUnsignedShort();
                        for (int j = 0; j < codeCount; j++) {
                            buf.readUnsignedInt(); // dtc
                            buf.readUnsignedInt(); // status
                            codes.add(buf.readCharSequence(
                                    buf.readUnsignedShort(), StandardCharsets.US_ASCII).toString().trim());
                        }
                    }
                    position.set(Position.KEY_DTCS, String.join(" ", codes));
                    getLastLocation(position, time);
                    decodeCoordinates(position, deviceSession, buf);
                    position.setTime(time);
                    break;
                case 0x03:
                    count = buf.readUnsignedByte();
                    for (int i = 0; i < count; i++) {
                        int id = buf.readUnsignedByte();
                        int length = buf.readUnsignedByte();
                        switch (id) {
                            case 0x01:
                                position.addAlarm(Position.ALARM_POWER_RESTORED);
                                break;
                            case 0x02:
                                position.addAlarm(Position.ALARM_POWER_CUT);
                                break;
                            case 0x1A:
                                position.addAlarm(Position.ALARM_ACCELERATION);
                                break;
                            case 0x1B:
                                position.addAlarm(Position.ALARM_BRAKING);
                                break;
                            case 0x1C:
                                position.addAlarm(Position.ALARM_CORNERING);
                                break;
                            case 0x1D:
                            case 0x1E:
                            case 0x1F:
                                position.addAlarm(Position.ALARM_LANE_CHANGE);
                                break;
                            case 0x23:
                                position.addAlarm(Position.ALARM_FATIGUE_DRIVING);
                                break;
                            case 0x26:
                            case 0x27:
                            case 0x28:
                                position.addAlarm(Position.ALARM_ACCIDENT);
                                break;
                            case 0x31:
                            case 0x32:
                                position.addAlarm(Position.ALARM_DOOR);
                                break;
                            default:
                                LOGGER.warn("Huabao [{}] unparsed transparent 0xf0/0x03 alarm {}: {}",
                                        deviceSession.getUniqueId(), String.format("0x%02x", id),
                                        hex(buf, buf.readerIndex(), length));
                                break;
                        }
                        buf.skipBytes(length);
                    }
                    getLastLocation(position, time);
                    decodeCoordinates(position, deviceSession, buf);
                    position.setTime(time);
                    break;
                case 0x0B:
                    if (buf.readUnsignedByte() > 0) {
                        position.set(Position.KEY_VIN, buf.readCharSequence(17, StandardCharsets.US_ASCII).toString());
                    }
                    getLastLocation(position, time);
                    break;
                case 0x15:
                    int event = buf.readInt();
                    switch (event) {
                        case 51 -> position.addAlarm(Position.ALARM_ACCELERATION);
                        case 52 -> position.addAlarm(Position.ALARM_BRAKING);
                        case 53 -> position.addAlarm(Position.ALARM_CORNERING);
                        case 54 -> position.addAlarm(Position.ALARM_LANE_CHANGE);
                        case 56 -> position.addAlarm(Position.ALARM_ACCIDENT);
                        default -> position.set(Position.KEY_EVENT, event);
                    }
                    getLastLocation(position, time);
                    break;
                default:
                    LOGGER.warn("Huabao [{}] unparsed transparent 0xf0 subtype {}: {}",
                            deviceSession.getUniqueId(), String.format("0x%02x", subtype),
                            hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
                    return null;
            }

            return position;

        } else if (type == 0xFF) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            position.setValid(true);
            position.setTime(readDate(buf, deviceSession.get(DeviceSession.KEY_TIMEZONE)));
            position.setLatitude(buf.readInt() * 0.000001);
            position.setLongitude(buf.readInt() * 0.000001);
            position.setAltitude(buf.readShort());
            position.setSpeed(UnitsConverter.knotsFromKph(buf.readUnsignedShort() * 0.1));
            position.setCourse(buf.readUnsignedShort());

            if (buf.readableBytes() > 2) {
                LOGGER.warn("Huabao [{}] unparsed transparent 0xff trailing data: {}",
                        deviceSession.getUniqueId(), hex(buf, buf.readerIndex(), buf.readableBytes() - 2));
            }

            return position;

        } else {

            LOGGER.warn("Huabao [{}] unparsed transparent type {}: {}",
                    deviceSession.getUniqueId(), String.format("0x%02x", type),
                    hex(buf, buf.readerIndex(), buf.readableBytes() - 2));

        }

        return null;
    }

}
