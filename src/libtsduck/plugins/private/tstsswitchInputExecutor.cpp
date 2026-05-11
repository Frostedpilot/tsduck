//----------------------------------------------------------------------------
//
// TSDuck - The MPEG Transport Stream Toolkit
// Copyright (c) 2005-2026, Thierry Lelegard
// BSD-2-Clause license, see LICENSE.txt file or https://tsduck.io/license
//
//----------------------------------------------------------------------------

#include "tstsswitchInputExecutor.h"
#include "tstsswitchCore.h"
#include "tsPESPacket.h"
#include <vector>


//----------------------------------------------------------------------------
// Constructor and destructor.
//----------------------------------------------------------------------------

ts::tsswitch::InputExecutor::InputExecutor(const InputSwitcherArgs& opt,
                                           const PluginEventHandlerRegistry& handlers,
                                           size_t index,
                                           Core& core,
                                           Report& log) :

    // Input threads have a high priority to be always ready to load incoming packets in the buffer.
    PluginExecutor(opt, handlers, PluginType::INPUT, opt.inputs[index], ThreadAttributes().setPriority(ThreadAttributes::GetHighPriority()), core, log),
    _input(dynamic_cast<InputPlugin*>(PluginThread::plugin())),
    _pluginIndex(index),
    _buffer(opt.buffered_packets),
    _metadata(opt.buffered_packets),
    _duck(&log),
    _demux(_duck, this, {TID_PMT})
{
    // Make sure that the input plugins display their index.
    setLogName(UString::Format(u"%s[%d]", pluginName(), _pluginIndex));
}

ts::tsswitch::InputExecutor::~InputExecutor()
{
    waitForTermination();
}


//----------------------------------------------------------------------------
// Implementation of TSP.
//----------------------------------------------------------------------------

size_t ts::tsswitch::InputExecutor::pluginIndex() const
{
    return _pluginIndex;
}


//----------------------------------------------------------------------------
// Start input.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::startInput(bool isCurrent)
{
    debug(u"received start request, current: %s", isCurrent);

    std::lock_guard<std::recursive_mutex> lock(_mutex);
    _isCurrent = isCurrent;
    _startRequest = true;
    _stopRequest = false;
    _todo.notify_one();
}


//----------------------------------------------------------------------------
// Stop input.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::stopInput()
{
    debug(u"received stop request");

    std::lock_guard<std::recursive_mutex> lock(_mutex);
    _startRequest = false;
    _stopRequest = true;
    _todo.notify_one();
}


//----------------------------------------------------------------------------
// Abort the input operation currently in progress in the plugin.
//----------------------------------------------------------------------------

bool ts::tsswitch::InputExecutor::abortInput()
{
    return _input != nullptr && _input->abortInput();
}


//----------------------------------------------------------------------------
// Set/reset as current input plugin. Do not start or stop it.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::setCurrent(bool isCurrent)
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    _isCurrent = isCurrent;
}


//----------------------------------------------------------------------------
// Terminate input.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::terminateInput()
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    _terminated = true;
    _todo.notify_one();
}


//----------------------------------------------------------------------------
// Clear input buffer.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::clearBuffer()
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    // Discard all packets, except those currently used by the output plugin.
    debug(u"clearing buffer: total %d packets, keeping %d packets currently in use", _outCount, _outCountInUse);
    _outCount = _outCountInUse;
    // Note: _outFirst does not change since the packets in use start at _outFirst.
}


//----------------------------------------------------------------------------
// Set wait for I-frame.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::setWaitIFrame(bool on)
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    if (on != _waitIFrame) {
        debug(u"setting wait-for-I-frame to %s", on);
        _droppedCount = 0;
        if (on) {
            _waitIFrameStartTime = monotonic_time::clock::now();
        }
    }
    _waitIFrame = on;
}

bool ts::tsswitch::InputExecutor::isWaitingIFrame() const
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    return _waitIFrame;
}


//----------------------------------------------------------------------------
// Signalization handling.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::handlePMT(const PMT& table, PID pid)
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);

    // Look for the first video stream in the PMT.
    for (const auto& it : table.streams) {
        if (StreamTypeIsVideo(it.second.stream_type)) {
            const CodecType codec = it.second.getCodec(_duck);
            if (_videoPID != it.first || _videoCodec != codec) {
                _videoPID = it.first;
                _videoCodec = codec;
                verbose(u"found video on PID 0x%X, codec %s", _videoPID, CodecTypeEnum().name(_videoCodec));
            }
            break;
        }
    }
}


//----------------------------------------------------------------------------
// Get some packets to output.
// Indirectly called from the output plugin when it needs some packets.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::getOutputArea(ts::TSPacket*& first, TSPacketMetadata*& data, size_t& count)
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    first = &_buffer[_outFirst];
    data = &_metadata[_outFirst];
    count = std::min(_outCount, _buffer.size() - _outFirst);
    _outCountInUse = count;
    _outputInUse = count > 0;
    _todo.notify_one();
}


//----------------------------------------------------------------------------
// Free an output area which was previously returned by getOutputArea().
// Indirectly called from the output plugin after sending packets.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::freeOutput(size_t count)
{
    std::lock_guard<std::recursive_mutex> lock(_mutex);
    if (count <= _outCount) {
        _outFirst = (_outFirst + count) % _buffer.size();
        _outCount -= count;
    }
    else {
        // Buffer was cleared while output was in use.
        _outFirst = 0;
        _outCount = 0;
    }
    _outCountInUse = 0;
    _outputInUse = false;
    _todo.notify_one();
}


//----------------------------------------------------------------------------
// Thread main loop.
//----------------------------------------------------------------------------

void ts::tsswitch::InputExecutor::main()
{
    debug(u"input thread started");

    while (!_terminated) {

        // 1. Wait for an input session to start.
        {
            std::unique_lock<std::recursive_mutex> lock(_mutex);
            while (!_terminated && !_startRequest) {
                _todo.wait(lock);
            }
            if (_terminated) {
                break;
            }
            // Start input session.
            _startRequest = false;
        }

        bool success = _input->start();
        _core.inputStarted(_pluginIndex, success);

        if (!success) {
            // Failed to start. Wait for next session or termination.
            continue;
        }

        // 2. Input session loop.
        while (!_terminated && !_stopRequest) {

            size_t inFirst = 0;
            size_t inCount = 0;

            // Wait for some space in the buffer.
            {
                std::unique_lock<std::recursive_mutex> lock(_mutex);
                while (!_terminated && !_stopRequest && _outCount >= _buffer.size()) {
                    if (_isCurrent || _opt.fast_switch) {
                        // Wait for the output thread to free some packets.
                        _todo.wait(lock);
                    }
                    else {
                        // Not the current input plugin in --fast-switch mode.
                        // Drop older packets, free at most --max-input-packets.
                        assert(_outFirst < _buffer.size());
                        const size_t freeCount = std::min(_opt.max_input_packets, _buffer.size() - _outFirst);
                        assert(freeCount <= _outCount);
                        _outFirst = (_outFirst + freeCount) % _buffer.size();
                        _outCount -= freeCount;
                    }
                }
                // Exit input when termination is requested.
                if (_stopRequest || _terminated) {
                    debug(u"exiting session: stop request: %s, terminated: %s", _stopRequest, _terminated);
                    break;
                }
                // There is some free buffer, compute first index and size of receive area.
                // The receive area is limited by end of buffer and max input size.
                inFirst = (_outFirst + _outCount) % _buffer.size();
                inCount = std::min(_opt.max_input_packets, std::min(_buffer.size() - _outCount, _buffer.size() - inFirst));
            }

            assert(inFirst < _buffer.size());
            assert(inFirst + inCount <= _buffer.size());

            // Reset packet metadata.
            for (size_t n = inFirst; n < inFirst + inCount; ++n) {
                _metadata[n].reset();
            }

            // Receive packets.
            if ((inCount = _input->receive(&_buffer[inFirst], &_metadata[inFirst], inCount)) == 0) {
                // End of input.
                debug(u"received end of input from plugin");
                break;
            }

            // Feed the demux for background discovery.
            for (size_t n = 0; n < inCount; ++n) {
                _demux.feedPacket(_buffer[inFirst + n]);
            }

            // If we are waiting for an I-frame, drop all packets until one is found.
            if (_waitIFrame) {
                if (monotonic_time::clock::now() - _waitIFrameStartTime >= cn::seconds(5)) {
                    debug(u"I-frame timeout (5s) reached, forcing resume");
                    {
                        std::lock_guard<std::recursive_mutex> lock(_mutex);
                        _waitIFrame = false;
                    }
                    _droppedCount = 0;
                }
            }

            if (_waitIFrame) {
                size_t foundPacketIndex = NPOS;
                _concat.clear();
                _pl_sizes.clear();

                // Lock for safe access to discovery results.
                PID videoPID = PID_NULL;
                CodecType videoCodec = CodecType::UNDEFINED;
                {
                    std::lock_guard<std::recursive_mutex> lock(_mutex);
                    videoPID = _videoPID;
                    videoCodec = _videoCodec;
                }

                for (size_t n = 0; n < inCount; ++n) {
                    const TSPacket& pkt(_buffer[inFirst + n]);

                    // Filter by video PID if known.
                    if (videoPID != PID_NULL && pkt.getPID() != videoPID) {
                        continue;
                    }

                    // We try to detect an I-frame by analyzing the PES payload.
                    if (pkt.getPUSI() && pkt.hasPayload()) {
                        // Concatenate payloads from this packet and subsequent packets in the received batch
                        // (up to a reasonable limit) and run FindIntraImage on the concatenated buffer.
                        const size_t MAX_CONCAT = 8192;  // bytes
                        _concat.clear();
                        _pl_sizes.clear();
                        _concat.reserve(MAX_CONCAT);
                        _pl_sizes.reserve(inCount - n);

                        for (size_t m = n; m < inCount && _concat.size() < MAX_CONCAT; ++m) {
                            const TSPacket& p2(_buffer[inFirst + m]);
                            // If we know the PID, only concatenate from that PID.
                            if (p2.hasPayload() && (videoPID == PID_NULL || p2.getPID() == videoPID)) {
                                const size_t psz = p2.getPayloadSize();
                                const size_t to_copy = std::min(psz, MAX_CONCAT - _concat.size());
                                _concat.insert(_concat.end(), p2.getPayload(), p2.getPayload() + to_copy);
                                _pl_sizes.push_back(to_copy);
                            }
                        }

                        // Search for PES start prefix (00 00 01) inside the concatenated buffer.
                        const uint8_t* const cdata = _concat.data();
                        const size_t csize = _concat.size();
                        for (size_t p = 0; p + 3 <= csize; ++p) {
                            if (cdata[p] == 0x00 && cdata[p + 1] == 0x00 && cdata[p + 2] == 0x01) {
                                // Check that there is a valid PES header at this position.
                                const size_t header = PESPacket::HeaderSize(cdata + p, csize - p);
                                if (header > 0) {
                                    // If a PES start was found, analyze from that position.
                                    size_t off = NPOS;
                                    if (videoCodec != CodecType::UNDEFINED) {
                                        // Use known codec.
                                        off = PESPacket::FindIntraImage(cdata + p, csize - p, ST_NULL, videoCodec);
                                        if (off != NPOS) {
                                            debug(u"found I-frame using cached codec %s", CodecTypeEnum().name(videoCodec));
                                        }
                                    }
                                    else {
                                        // Try multiple codecs since we don't know the exact format yet.
                                        off = PESPacket::FindIntraImage(cdata + p, csize - p);
                                        if (off != NPOS) {
                                            debug(u"found I-frame using generic detection");
                                        }
                                        if (off == NPOS) {
                                            off = PESPacket::FindIntraImage(cdata + p, csize - p, ST_NULL, CodecType::AVC);
                                            if (off != NPOS) {
                                                debug(u"found I-frame using AVC fallback");
                                            }
                                        }
                                        if (off == NPOS) {
                                            off = PESPacket::FindIntraImage(cdata + p, csize - p, ST_NULL, CodecType::HEVC);
                                            if (off != NPOS) {
                                                debug(u"found I-frame using HEVC fallback");
                                            }
                                        }
                                        if (off == NPOS) {
                                            off = PESPacket::FindIntraImage(cdata + p, csize - p, ST_NULL, CodecType::VVC);
                                            if (off != NPOS) {
                                                debug(u"found I-frame using VVC fallback");
                                            }
                                        }
                                    }
                                    if (off != NPOS) {
                                        // Found it! Map byte offset within concat buffer to packet index.
                                        size_t remaining = p + off;
                                        size_t packetOffset = 0;
                                        for (; packetOffset < _pl_sizes.size(); ++packetOffset) {
                                            if (remaining < _pl_sizes[packetOffset]) {
                                                break;
                                            }
                                            remaining -= _pl_sizes[packetOffset];
                                        }
                                        // Map _pl_sizes index back to actual packet index in _buffer.
                                        // We need to find which packet contributed to the packetOffset-th element of pl_sizes.
                                        size_t actualN = n;
                                        size_t contributedCount = 0;
                                        for (size_t m = n; m < inCount && contributedCount <= packetOffset; ++m) {
                                            const TSPacket& p2(_buffer[inFirst + m]);
                                            if (p2.hasPayload() && (videoPID == PID_NULL || p2.getPID() == videoPID)) {
                                                if (contributedCount == packetOffset) {
                                                    actualN = m;
                                                    break;
                                                }
                                                contributedCount++;
                                            }
                                        }
                                        foundPacketIndex = actualN;
                                        break;
                                    }
                                }
                            }
                            if (foundPacketIndex != NPOS) {
                                break;
                            }
                        }
                    }
                    if (foundPacketIndex != NPOS) {
                        break;
                    }
                }

                if (foundPacketIndex != NPOS) {
                    // Found sync point! Keep packets from this one and subsequent ones.
                    verbose(u"found sync point (I-frame) at packet index %d in received batch", foundPacketIndex);
                    _waitIFrame = false;
                    _droppedCount = 0;
                    // Shift remaining packets to the beginning of the receive area.
                    if (foundPacketIndex > 0) {
                        std::copy(&_buffer[inFirst + foundPacketIndex], &_buffer[inFirst + inCount], &_buffer[inFirst]);
                        std::copy(&_metadata[inFirst + foundPacketIndex], &_metadata[inFirst + inCount], &_metadata[inFirst]);
                        inCount -= foundPacketIndex;
                    }
                }
                else {
                    // Still waiting, drop all received packets.
                    _droppedCount += inCount;
                    if (_droppedCount >= 1000) {
                        debug(u"still waiting for I-frame, dropped %d packets so far...", _droppedCount);
                        _droppedCount = 0;
                    }
                    continue;
                }
            }

            addPluginPackets(inCount);

            // Fill input time stamps with monotonic clock if none was provided by the input plugin.
            // Only check the first returned packet. Assume that the input plugin generates time stamps for all or none.
            if (!_metadata[inFirst].hasInputTimeStamp()) {
                const cn::nanoseconds current = monotonic_time::clock::now() - _start_time;
                for (size_t n = 0; n < inCount; ++n) {
                    _metadata[inFirst + n].setInputTimeStamp(current, TimeSource::TSP);
                }
            }

            // Successfully received and filtered packets are now available for output.
            {
                std::lock_guard<std::recursive_mutex> lock(_mutex);
                _outCount += inCount;
            }

            _core.inputReceived(_pluginIndex);
        }

        // 3. End of input session.
        _input->stop();
        _core.inputStopped(_pluginIndex, true);
    }

    debug(u"input thread terminated");
}
