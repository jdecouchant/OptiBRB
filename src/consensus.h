#include "hotstuff/hotstuff.h"
#include "hotstuff/liveness.h"

using HotStuff = hotstuff::HotStuffNoSig;

class HotStuffApp : public HotStuff {
public:
HotStuffApp(uint32_t blk_size,
        hotstuff::ReplicaID rid,
        hotstuff::NetAddr listen_addr,
        hotstuff::pacemaker_bt pmaker,
        hotstuff::EventContext ec)
    : HotStuff(blk_size, rid, {}, listen_addr, std::move(pmaker), ec) {}

    void state_machine_execute(const hotstuff::Finality &fin) override {}
};