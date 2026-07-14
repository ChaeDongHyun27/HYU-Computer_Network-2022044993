#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <map>
#include <set>
#include <string>
#include <vector>

/*
 * ======================================================================
 *  사용자 중심 터미널 협업 채팅 프로그램 - 멀티스레드 서버
 * ======================================================================
 *
 * [대상 사용자]
 * 컴퓨터 실습실이나 소규모 팀에서 별도의 회원가입 없이 빠르게
 * 대화하고, 질문에 답하며, 간단한 의사결정을 함께 하는 사용자이다.
 *
 * [사용자의 불편과 해결 방법]
 * - 대화 상대를 구분하기 어려움: 닉네임, 접속 알림과 접속자 목록
 * - 특정 사용자에게만 말하고 싶음: 귓속말, 호출과 개인 음소거
 * - 중요한 안내가 일반 채팅에 묻힘: 공동 공지와 확인 현황
 * - 여러 사람의 의견을 정하기 어려움: 빠른 투표
 * - 채팅 때문에 집중하기 어려움: 집중 모드와 놓친 메시지 확인
 * - 오타와 잘못된 정보를 바로잡고 싶음: 시간제한 없는 수정·삭제
 * - 중요한 메시지를 다시 보고 싶음: 접속 중 개인 보관함
 * - 정답이나 스포일러를 원하지 않는데 보게 됨: 선택 공개 메시지
 * - 좋은 답변을 한 사용자를 격려하고 싶음: 칭찬 포인트와 칭호
 * - 터미널에서도 감정을 표현하고 싶음: 로봇 ASCII 스탬프
 *
 * [기능별 상세 설계]
 * 1. 닉네임과 접속 관리
 *    사용자는 접속할 때 닉네임을 정하며, 중복 닉네임과 공백·제어 문자가
 *    포함된 닉네임은 거절한다. 입장과 퇴장 시 전체 알림을 보내고 /who로
 *    현재 접속자, 자리 비움 사유, 접속 시간을 한 번에 확인할 수 있다.
 *
 * 2. 일반 채팅, 답장과 호출
 *    모든 공개 메시지에 고유 번호와 작성 시각을 붙여 대화가 빨라도
 *    /reply 번호 내용으로 정확한 메시지를 가리킬 수 있게 하였다.
 *    본문에 @닉네임이 있으면 해당 사용자에게 눈에 띄는 호출 알림을 주며,
 *    사용자는 /notify off로 호출 소리와 강조를 직접 끌 수 있다.
 *
 * 3. 귓속말, 자리 비움과 음소거
 *    /w 닉네임 내용은 발신자와 수신자에게만 보인다. 수신자가 자리 비움
 *    상태이면 발신자에게 사유를 알려 바로 답하기 어려운 상황을 이해시킨다.
 *    원하지 않는 상대의 공개 메시지는 /mute로 개인 화면에서만 숨길 수 있고,
 *    누가 자신을 음소거했는지는 공개하지 않아 불필요한 갈등을 줄인다.
 *
 * 4. 로봇 ASCII 스탬프
 *    그래픽을 사용할 수 없는 터미널에서도 happy, sad, angry, surprise,
 *    love, cheer 로봇 그림으로 감정을 표현한다. /art list로 목록을 보고
 *    /art 이름으로 전송한다. 사용자의 선택에 따라 재사용 대기시간은 없다.
 *
 * 5. 빠른 투표
 *    /poll 질문 | 선택1 | 선택2 형식으로 2~6개의 선택지를 만든다.
 *    한 번에 하나의 투표만 진행되며 닉네임당 한 표만 허용한다. 누구나
 *    중간 결과를 볼 수 있지만 종료는 만든 사람만 할 수 있어 진행 책임을
 *    분명히 하였다.
 *
 * 6. 공동 공지와 확인 현황
 *    관리자를 따로 두지 않고 누구나 /notice 내용으로 공지를 등록·교체하고
 *    /notice clear로 내릴 수 있다. 대신 작성자와 시각을 표시하고 잦은 변경을
 *    막기 위해 변경 동작 사이에 5초 간격을 둔다. /notice ack로 읽었음을
 *    표시하고 /notice status로 확인자와 미확인자를 구분할 수 있다.
 *
 * 7. 집중 모드와 놓친 메시지
 *    /focus 분을 실행하면 정한 시간 동안 일반 공개 채팅을 화면에 띄우지
 *    않는다. 다만 공지·귓속말·자신을 부른 메시지는 계속 전달해 중요한
 *    연락은 놓치지 않는다. 숨긴 메시지는 최대 100개까지 보관하며 /catchup
 *    으로 나중에 읽을 수 있고 /focus off로 즉시 해제할 수 있다.
 *
 * 8. 예약 메시지
 *    /later 10m 내용처럼 1~60분 뒤에 보낼 메시지를 등록한다. 작성자는
 *    /later list로 남은 시간을 확인하고 /later cancel 번호로 취소할 수 있다.
 *    전송 시점에 작성자가 퇴장했더라도 예약 당시 이름으로 전체에 전달한다.
 *
 * 9. 메시지 수정·삭제와 개인 보관함
 *    작성자는 서버가 실행 중인 동안 시간제한 없이 자신의 공개 메시지를
 *    /edit 또는 /delete로 정정할 수 있다. 터미널의 이미 출력된 글을 지울 수
 *    없으므로 같은 번호의 수정·삭제 안내를 새로 보내 기록의 변화를 알린다.
 *    /save로 필요한 글을 개인 목록에 담을 수 있으며 이 목록은 접속 종료 시
 *    사라져 서버에 불필요한 개인 기록을 남기지 않는다.
 *
 * 10. 선택 공개 메시지
 *    /spoiler 내용은 본문 대신 작성자와 메시지 번호만 공개한다. 내용을
 *    보고 싶은 사람만 /reveal 번호를 입력하게 하여 정답이나 스포일러를
 *    원치 않는 사람의 선택권을 보장한다.
 *
 * 11. 질문·답변·칭찬 포인트와 칭호
 *    /q 질문으로 질문 번호를 만들고 다른 사용자는 /reply 질문번호 답변으로
 *    답한다. 질문 작성자만 /praise 답변번호로 가장 도움이 된 답변 하나를
 *    선택할 수 있으며 자기 답변은 칭찬할 수 없다. 선택된 답변자에게 1점을
 *    주고 누적 점수에 따라 견습 답변자부터 터미널 멘토까지 칭호를 표시한다.
 *    칭찬된 질문이나 답변이 삭제되면 점수도 회수하여 기록과 보상이 일치한다.
 *
 * 12. 미해결 질문 모아보기
 *    실시간 채팅에서는 질문이 위로 밀려 답변받지 못할 수 있다. /questions는
 *    아직 칭찬된 답변이 없는 질문만 모아 보여 주고 /questions all은 해결된
 *    질문까지 함께 보여 준다. /question 질문번호를 입력하면 해당 질문과
 *    연결된 모든 답변을 한 화면에서 비교할 수 있다. 질문자가 /praise로
 *    답변을 선택하면 자동으로 해결 상태가 되며, 선택된 답변이 삭제되어
 *    포인트가 회수되면 다시 미해결 상태로 돌아간다.
 *
 * 13. 채팅 검색
 *    /search 키워드로 본문을, /search user 닉네임으로 작성자를 검색하고
 *    /search recent 개수로 최근 메시지를 다시 확인한다. 삭제된 메시지와
 *    선택 공개 메시지는 결과에서 제외하여 삭제 의도와 스포일러 선택권을
 *    지킨다. 음소거한 사용자의 글도 검색 결과에 표시하지 않는다.
 *
 * 14. 협업 활동 요약
 *    /recap은 현재 접속자와 서버 실행 중 참여자, 메시지·답변·질문 해결률,
 *    칭찬 포인트, 투표, 미해결 질문과 공지를 한 화면에 정리한다. 대화 전체를
 *    다시 읽지 않아도 현재 협업 진행 상황을 빠르게 파악할 수 있게 하였다.
 *
 * 15. 익명 질문
 *    질문하기 부담스러운 사용자는 /anonq 질문내용으로 이름을 숨길 수 있다.
 *    서버는 권한 확인을 위해 실제 작성자를 내부에 보관하지만 화면, 질문 목록,
 *    상세 보기, 검색, 수정·삭제 안내와 칭찬 알림에서는 '익명 질문자'로만
 *    표시한다. 따라서 익명이어도 작성자 본인만 수정·삭제·답변 채택이 가능하다.
 *
 * 16. 내 메시지 시각적 구분
 *    같은 공개 메시지도 작성자 본인에게는 SELF 종류로, 다른 사용자에게는
 *    기존 종류로 전달한다. 클라이언트는 SELF만 별도 색상과 들여쓰기로 보여
 *    대화 흐름을 빠르게 구분한다. '[나]'라는 추가 표시는 사용하지 않고 기존
 *    닉네임을 유지하며, 익명 질문은 본인 화면에서도 익명성을 그대로 지킨다.
 *
 * [사용자 선택권과 개인정보]
 * 호출 알림, 음소거와 집중 모드는 사용자가 직접 선택한다. 귓속말은
 * 공개 기록에 저장하지 않고 개인 보관함은 연결 종료 시 삭제한다.
 * 서버를 재시작하면 공지, 투표, 예약, 메시지와 포인트도 초기화된다.
 */

namespace {

constexpr int MAX_CLIENTS = 64;
constexpr std::size_t MAX_LINE = 4096;
constexpr std::size_t MAX_TEXT = 1500;
constexpr std::size_t MAX_MISSED = 100;

enum class MessageType { PUBLIC_MESSAGE, QUESTION, ANSWER, SPOILER };
enum class ReadResult { LINE, CLOSED, ERROR, TOO_LONG };

struct Profile { std::string name; int points = 0; };

/*
 * 공개 메시지 한 건의 상태이다. reference_id는 답장이 가리키는 원문 번호,
 * praised_answer_id는 질문자가 선택한 답변 번호이다. 수정·삭제 여부까지
 * 남겨 두어 이미 바뀐 메시지를 다시 수정하거나 칭찬하지 못하게 한다.
 * anonymous는 익명 질문 여부이며 author는 권한 검사를 위해 실제 이름을
 * 유지하되 사용자에게 출력할 때는 절대 직접 사용하지 않는다.
 */
struct Message {
    int id = 0;
    MessageType type = MessageType::PUBLIC_MESSAGE;
    std::string author;
    std::string text;
    std::string time;
    int reference_id = 0;
    int praised_answer_id = 0;
    bool edited = false;
    bool deleted = false;
    bool anonymous = false;
};

/*
 * 접속자마다 서로 다른 사용자 설정을 저장한다. 알림, 음소거, 보관함,
 * 집중 모드는 개인 선택이므로 전역 설정이 아닌 Client 안에 둔다.
 */
struct Client {
    int socket = -1;
    std::string nickname;
    std::chrono::steady_clock::time_point joined_at;
    bool notify_enabled = true;
    std::string away_reason;
    std::set<std::string> muted;
    std::vector<int> saved;
    bool focus_active = false;
    std::chrono::steady_clock::time_point focus_until;
    std::vector<std::string> missed;
    std::chrono::steady_clock::time_point last_notice_action{};
};

struct Notice {
    bool active = false;
    std::string text, author, time;
    std::set<std::string> acknowledgers;
};

struct Poll {
    bool active = false;
    int id = 0;
    std::string creator, question;
    std::vector<std::string> options;
    std::map<std::string, int> votes;
};

struct Scheduled {
    int id = 0;
    std::string author, text;
    std::chrono::system_clock::time_point due;
};

std::vector<Client*> clients;
std::vector<Message> messages;
std::vector<Scheduled> schedules;
std::map<std::string, Profile> profiles;
Notice notice;
Poll poll_state;
int next_message_id = 1, next_poll_id = 1, next_schedule_id = 1;
pthread_mutex_t state_mutex = PTHREAD_MUTEX_INITIALIZER;

class Lock {
public:
    Lock() { pthread_mutex_lock(&state_mutex); }
    ~Lock() { pthread_mutex_unlock(&state_mutex); }
    Lock(const Lock&) = delete;
    Lock& operator=(const Lock&) = delete;
};

/* TCP는 한 번의 recv가 메시지 한 줄과 일치하지 않으므로 줄바꿈까지 모아서 읽는다. */
class LineReader {
public:
    ReadResult next(int socket, std::string& line) {
        while (true) {
            const std::size_t pos = buffer_.find('\n');
            if (pos != std::string::npos) {
                if (pos > MAX_LINE) return ReadResult::TOO_LONG;
                line = buffer_.substr(0, pos);
                buffer_.erase(0, pos + 1);
                if (!line.empty() && line.back() == '\r') line.pop_back();
                return ReadResult::LINE;
            }
            if (buffer_.size() > MAX_LINE) return ReadResult::TOO_LONG;
            char part[512];
            const ssize_t count = recv(socket, part, sizeof(part), 0);
            if (count > 0) buffer_.append(part, static_cast<std::size_t>(count));
            else if (count == 0) return ReadResult::CLOSED;
            else if (errno != EINTR) return ReadResult::ERROR;
        }
    }
private:
    std::string buffer_;
};

bool starts_with(const std::string& value, const std::string& prefix) {
    return value.size() >= prefix.size() && value.compare(0, prefix.size(), prefix) == 0;
}

std::string trim(const std::string& value) {
    const std::size_t first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) return "";
    const std::size_t last = value.find_last_not_of(" \t\r\n");
    return value.substr(first, last - first + 1);
}

std::string lower(std::string value) {
    for (char& ch : value) {
        const unsigned char byte = static_cast<unsigned char>(ch);
        if (byte < 128) ch = static_cast<char>(std::tolower(byte));
    }
    return value;
}

std::size_t utf8_count(const std::string& value) {
    std::size_t count = 0;
    for (unsigned char ch : value) if ((ch & 0xc0) != 0x80) ++count;
    return count;
}

std::string clean(const std::string& value) {
    std::string result;
    for (unsigned char ch : value) {
        if (ch == '\t') result.push_back(' ');
        else if (ch >= 0x20 && ch != 0x7f) result.push_back(static_cast<char>(ch));
    }
    return trim(result);
}

bool parse_number(const std::string& text, int& result) {
    if (text.empty()) return false;
    char* end = nullptr;
    const long value = std::strtol(text.c_str(), &end, 10);
    if (*end != '\0' || value < 0 || value > 1000000000L) return false;
    result = static_cast<int>(value);
    return true;
}

std::string clock_text() {
    const std::time_t now = std::time(nullptr);
    std::tm local{};
    localtime_r(&now, &local);
    char output[16];
    std::strftime(output, sizeof(output), "%H:%M:%S", &local);
    return output;
}

std::string time_text(const std::chrono::system_clock::time_point& point) {
    const std::time_t value = std::chrono::system_clock::to_time_t(point);
    std::tm local{};
    localtime_r(&value, &local);
    char output[16];
    std::strftime(output, sizeof(output), "%H:%M:%S", &local);
    return output;
}

bool send_all(int socket, const std::string& packet) {
    std::size_t total = 0;
    while (total < packet.size()) {
        const ssize_t sent = send(socket, packet.data() + total, packet.size() - total, 0);
        if (sent > 0) total += static_cast<std::size_t>(sent);
        else if (sent < 0 && errno == EINTR) continue;
        else return false;
    }
    return true;
}

void send_to(Client* client, const std::string& packet) { send_all(client->socket, packet); }

Client* find_client(const std::string& name) {
    const std::string key = lower(name);
    for (Client* client : clients) if (lower(client->nickname) == key) return client;
    return nullptr;
}

Message* find_message(int id) {
    for (Message& message : messages) if (message.id == id) return &message;
    return nullptr;
}

std::string title(int points) {
    if (points >= 10) return "터미널 멘토";
    if (points >= 6) return "지식 로봇";
    if (points >= 3) return "문제 해결사";
    if (points >= 1) return "도움의 손길";
    return "견습 답변자";
}

std::string user_title(const std::string& name) {
    const auto it = profiles.find(lower(name));
    return title(it == profiles.end() ? 0 : it->second.points);
}

bool is_anonymous_question(const Message& message) {
    return message.type == MessageType::QUESTION && message.anonymous;
}

/* 익명 질문의 실제 작성자가 목록·검색·알림에 실수로 노출되지 않게 출력 이름을 한곳에서 결정한다. */
std::string shown_author(const Message& message) {
    return is_anonymous_question(message) ? "익명 질문자" : message.author;
}

std::string shown_title(const Message& message) {
    return is_anonymous_question(message) ? "익명" : user_title(message.author);
}

bool is_muted(const Client* receiver, const std::string& sender) {
    return receiver->muted.count(lower(sender)) != 0;
}

bool mentions(const std::string& text, const std::string& name) {
    const std::string source = lower(text), token = "@" + lower(name);
    std::size_t pos = source.find(token);
    while (pos != std::string::npos) {
        const std::size_t end = pos + token.size();
        if (end == source.size() || std::isspace(static_cast<unsigned char>(source[end])) ||
            std::ispunct(static_cast<unsigned char>(source[end]))) return true;
        pos = source.find(token, pos + 1);
    }
    return false;
}

void broadcast_system(const std::string& packet) {
    for (Client* client : clients) send_to(client, packet);
}

void remember(Client* client, std::string packet) {
    if (!packet.empty() && packet.back() == '\n') packet.pop_back();
    if (client->missed.size() >= MAX_MISSED) client->missed.erase(client->missed.begin());
    client->missed.push_back(packet);
}

bool focusing(Client* client) {
    if (!client->focus_active) return false;
    if (std::chrono::steady_clock::now() < client->focus_until) return true;
    client->focus_active = false;
    send_to(client, "FOCUS 집중 모드가 끝났습니다. 놓친 메시지: " +
            std::to_string(client->missed.size()) + "개 (/catchup으로 확인)\n");
    return false;
}

/*
 * [공개 메시지 전달]
 * 같은 메시지라도 수신자가 발신자를 음소거했으면 보내지 않는다. 집중 모드
 * 사용자에게는 일반 메시지를 즉시 표시하지 않고 missed 목록에 저장한다.
 * 단, @닉네임으로 직접 호출된 메시지는 집중 중에도 전달하고 알림 설정이
 * 켜져 있을 때만 호출용 강조 표시를 붙인다.
 */
void broadcast_user(const std::string& sender, const std::string& text,
                    const std::string& normal, const std::string& called = "",
                    const std::string& self = "") {
    for (Client* receiver : clients) {
        const bool own_message = lower(receiver->nickname) == lower(sender);
        if (!own_message && is_muted(receiver, sender)) continue;
        if (own_message && !self.empty()) { send_to(receiver, self); continue; }
        const bool mentioned = mentions(text, receiver->nickname);
        if (!own_message && focusing(receiver) && !mentioned) {
            remember(receiver, normal);
            continue;
        }
        send_to(receiver, mentioned && receiver->notify_enabled && !called.empty() ? called : normal);
    }
}

/* 기존 메시지 종류를 제거하고 SELF를 붙여 본문 형식은 유지한 채 작성자용임을 알린다. */
std::string self_packet(const std::string& normal) {
    const std::size_t space = normal.find(' ');
    return "SELF " + (space == std::string::npos ? normal : normal.substr(space + 1));
}

std::string message_packet(const Message& message, bool called) {
    std::string prefix = called ? "MENTION " : "CHAT ";
    std::string label;
    if (message.type == MessageType::QUESTION) {
        if (!called) prefix = "QUESTION ";
        label = message.anonymous ? "[익명 Q#" + std::to_string(message.id) + "]"
                                  : "[Q#" + std::to_string(message.id) + "]";
    } else if (message.type == MessageType::ANSWER) {
        if (!called) prefix = "REPLY ";
        label = "[A#" + std::to_string(message.id) + " -> Q#" +
                std::to_string(message.reference_id) + "]";
    } else if (message.reference_id != 0) {
        if (!called) prefix = "REPLY ";
        label = "[#" + std::to_string(message.id) + " -> #" +
                std::to_string(message.reference_id) + "]";
    } else label = "[#" + std::to_string(message.id) + "]";
    if (message.edited) label += "[수정됨]";
    return prefix + label + "[" + message.time + "][" + shown_title(message) +
           "] " + shown_author(message) + ": " + message.text + "\n";
}

Message& add_message(MessageType type, const std::string& author,
                     const std::string& text, int reference = 0, bool anonymous = false) {
    messages.push_back({next_message_id++, type, author, text, clock_text(),
                        reference, 0, false, false, anonymous});
    return messages.back();
}

void publish(Message& message) {
    const std::string normal = message_packet(message, false);
    broadcast_user(message.author, message.text, normal, message_packet(message, true),
                   self_packet(normal));
}

void error(Client* client, const std::string& text) { send_to(client, "ERR " + text + "\n"); }

/*
 * [닉네임 검사]
 * 화면에 표시되는 글자 수를 기준으로 2~20자를 허용한다. 공백과 '/'는
 * 사용자 구분과 명령어 해석을 혼란스럽게 하므로 사용할 수 없게 하였다.
 * 중복 여부는 실제 접속자 목록을 확인하는 handle_client에서 따로 검사한다.
 */
bool valid_nickname(const std::string& nickname, std::string& reason) {
    if (utf8_count(nickname) < 2 || utf8_count(nickname) > 20 || nickname.size() > 60) {
        reason = "닉네임은 2~20자로 입력하세요.";
        return false;
    }
    for (unsigned char ch : nickname) {
        if (ch < 128 && (std::isspace(ch) || std::iscntrl(ch) || ch == '/')) {
            reason = "닉네임에는 공백, 제어 문자와 '/'를 사용할 수 없습니다.";
            return false;
        }
    }
    return true;
}

std::string connected_time(const Client* client) {
    const long long total = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::steady_clock::now() - client->joined_at).count();
    std::string result;
    if (total >= 3600) result += std::to_string(total / 3600) + "시간 ";
    if (total >= 60) result += std::to_string((total % 3600) / 60) + "분 ";
    return result + std::to_string(total % 60) + "초";
}

/* /who 요청자에게만 현재 접속자, 칭호, 자리 비움 상태를 목록으로 보낸다. */
void send_users(Client* requester) {
    send_to(requester, "USERS ========== 현재 접속자 " + std::to_string(clients.size()) + "명 ==========\n");
    for (Client* client : clients) {
        std::string line = "USERS - " + client->nickname + " [" + user_title(client->nickname) + "]";
        if (!client->away_reason.empty()) line += " [자리 비움: " + client->away_reason + "]";
        send_to(requester, line + "\n");
    }
    send_to(requester, "USERS ========================================\n");
}

/*
 * [귓속말]
 * /w 닉네임 내용에서 첫 단어를 수신자로 해석한다. 내용은 공개 메시지 목록에
 * 저장하지 않고 두 사용자에게만 전달한다. 상대가 음소거했을 때 발신자에게
 * 그 사실을 알려 주지 않으며, 자리 비움 중이면 사유만 추가로 안내한다.
 */
void whisper(Client* sender, const std::string& argument) {
    const std::size_t space = argument.find(' ');
    if (space == std::string::npos) { error(sender, "사용법: /w 닉네임 메시지"); return; }
    Client* target = find_client(argument.substr(0, space));
    const std::string text = clean(argument.substr(space + 1));
    if (!target) { error(sender, "대상 사용자를 찾을 수 없습니다."); return; }
    if (text.empty()) { error(sender, "빈 귓속말은 보낼 수 없습니다."); return; }
    const std::string time = clock_text();
    if (!is_muted(target, sender->nickname))
        send_to(target, "WHISPER [" + time + "] " + sender->nickname + " -> 나: " + text + "\n");
    if (target != sender)
        send_to(sender, "SENT [" + time + "] 나 -> " + target->nickname + ": " + text + "\n");
    if (!target->away_reason.empty())
        send_to(sender, "SYS " + target->nickname + "님은 자리 비움 상태입니다: " +
                target->away_reason + "\n");
}

const std::map<std::string, std::vector<std::string>>& arts() {
    static const std::map<std::string, std::vector<std::string>> value = {
        {"happy", {"        .-.","         |","     .-------------.","    / .---------. \\",
                   "   | |  ^   ^  | |","   | |   \\_/   | |","    \\ '---------' /",
                   "     '------+------'","        /  |  \\","       /___|___\\","          / \\","         /___\\"}},
        {"sad", {"        .-.","         |","     .-------------.","    / .---------. \\",
                 "   | |  T   T  | |","   | |   /-\\   | |","    \\ '---------' /",
                 "     '------+------'","        /  |  \\","       /___|___\\","          / \\","         /___\\"}},
        {"angry", {"        .-.","         |","     .-------------.","    / .---------. \\",
                   "   | |  \\   /  | |","   | |   >_<   | |","    \\ '---------' /",
                   "     '------+------'","       _/  |  \\_","      /____|____\\","          / \\","         /___\\"}},
        {"surprise", {"        .-.","         |","     .-------------.","    / .---------. \\",
                      "   | |  O   O  | |","   | |    O    | |","    \\ '---------' /",
                      "     '------+------'","        /  |  \\","       /___|___\\","          / \\","         /___\\"}},
        {"love", {"       **       **","     ******   ******","    *****************",
                  "     ***************","       ***********","         *******","           ***","            *",
                  "        .-------.","       |  ^   ^  |","       |   \\_/   |","        '-------'"}},
        {"cheer", {"        YOU CAN DO IT!","","       *     .-.     *","        \\     |     /",
                   "         .---------.","        |  ^   ^  |","        |   \\_/   |",
                   "         '----+----'","             \\o/","              |","             / \\"}}
    };
    return value;
}

/*
 * [로봇 ASCII 스탬프]
 * /art list는 사용할 수 있는 감정 이름만 요청자에게 보여 주고, /art 이름은
 * 선택한 그림을 전체에 보낸다. 줄 너비가 검증된 그림만 제공해 터미널 화면
 * 깨짐을 줄였다. 음소거·집중 설정은 일반 채팅과 동일하게 적용하지만,
 * 사용자가 자유롭게 감정을 표현하도록 스탬프 전송 대기시간은 두지 않는다.
 */
void send_art(Client* sender, const std::string& name) {
    if (name == "list") {
        send_to(sender, "ART 사용 가능한 스탬프: happy, sad, angry, surprise, love, cheer\n");
        return;
    }
    const auto art = arts().find(name);
    if (art == arts().end()) { error(sender, "존재하지 않는 스탬프입니다. /art list를 확인하세요."); return; }
    const std::string header = "ART [" + clock_text() + "][" + user_title(sender->nickname) + "] " +
                               sender->nickname + "님의 로봇 ASCII 스탬프: " + name + "\n";
    for (Client* receiver : clients) {
        if (receiver != sender && is_muted(receiver, sender->nickname)) continue;
        if (receiver != sender && focusing(receiver)) {
            remember(receiver, "SYS [놓친 ASCII 스탬프] " + sender->nickname + ": " + name + "\n");
            continue;
        }
        send_to(receiver, header);
        for (const std::string& row : art->second) send_to(receiver, "ART " + row + "\n");
    }
}

std::vector<std::string> split_bar(const std::string& value) {
    std::vector<std::string> result;
    std::size_t start = 0;
    while (true) {
        const std::size_t bar = value.find('|', start);
        result.push_back(trim(value.substr(start, bar == std::string::npos ? std::string::npos : bar - start)));
        if (bar == std::string::npos) break;
        start = bar + 1;
    }
    return result;
}

/* only가 있으면 요청자에게만 중간 결과를, 없으면 종료 결과를 전체에 보낸다. */
void poll_result(Client* only = nullptr) {
    if (!poll_state.active) { if (only) error(only, "현재 진행 중인 투표가 없습니다."); return; }
    std::vector<int> count(poll_state.options.size(), 0);
    for (const auto& vote : poll_state.votes) ++count[static_cast<std::size_t>(vote.second)];
    auto output = [&](const std::string& line) { if (only) send_to(only, line); else broadcast_system(line); };
    output("POLL ========== 투표 #" + std::to_string(poll_state.id) + " 결과 ==========\n");
    output("POLL " + poll_state.question + "\n");
    for (std::size_t i = 0; i < poll_state.options.size(); ++i)
        output("POLL " + std::to_string(i + 1) + ". " + poll_state.options[i] +
               " [" + std::to_string(count[i]) + "표]\n");
    output("POLL 총 참여: " + std::to_string(poll_state.votes.size()) + "명\n");
}

/*
 * [빠른 투표 생성]
 * 질문과 선택지는 '|'로 나누며 최소 2개, 최대 6개의 선택지를 허용한다.
 * 동시에 여러 투표가 섞이지 않도록 한 번에 하나만 진행한다. 각 부분을
 * 100자로 제한해 지나치게 긴 투표가 채팅 화면을 차지하지 않게 하였다.
 */
void create_poll(Client* creator, const std::string& argument) {
    if (poll_state.active) { error(creator, "이미 진행 중인 투표가 있습니다."); return; }
    const auto parts = split_bar(argument);
    if (parts.size() < 3 || parts.size() > 7) {
        error(creator, "사용법: /poll 질문 | 선택지1 | 선택지2 (최대 6개)"); return;
    }
    for (const std::string& part : parts)
        if (part.empty() || utf8_count(part) > 100) { error(creator, "질문과 선택지는 1~100자여야 합니다."); return; }
    poll_state = {};
    poll_state.active = true; poll_state.id = next_poll_id++;
    poll_state.creator = creator->nickname; poll_state.question = parts[0];
    poll_state.options.assign(parts.begin() + 1, parts.end());
    broadcast_system("POLL ========== 새 투표 #" + std::to_string(poll_state.id) + " ==========\n");
    broadcast_system("POLL " + poll_state.question + "\n");
    for (std::size_t i = 0; i < poll_state.options.size(); ++i)
        broadcast_system("POLL " + std::to_string(i + 1) + ". " + poll_state.options[i] + "\n");
    broadcast_system("POLL 투표: /vote 번호 (생성자: " + creator->nickname + ")\n");
}

/* 닉네임을 표의 키로 사용하므로 한 사람의 재투표는 기존 선택을 변경한다. */
void vote(Client* client, const std::string& value) {
    int number = 0;
    if (!poll_state.active) { error(client, "현재 진행 중인 투표가 없습니다."); return; }
    if (!parse_number(value, number) || number < 1 || static_cast<std::size_t>(number) > poll_state.options.size()) {
        error(client, "올바른 선택지 번호를 입력하세요."); return;
    }
    poll_state.votes[lower(client->nickname)] = number - 1;
    send_to(client, "POLL " + std::to_string(number) + "번에 투표했습니다.\n");
    broadcast_system("SYS " + client->nickname + "님이 투표했습니다. 현재 참여: " +
                     std::to_string(poll_state.votes.size()) + "명\n");
}

/* 투표 생성자만 종료할 수 있고, 종료 직전에 최종 집계 결과를 전체에 공개한다. */
void close_poll(Client* client) {
    if (!poll_state.active) { error(client, "현재 진행 중인 투표가 없습니다."); return; }
    if (lower(poll_state.creator) != lower(client->nickname)) {
        error(client, "투표를 만든 사용자만 종료할 수 있습니다."); return;
    }
    poll_result();
    broadcast_system("SYS " + client->nickname + "님이 투표를 종료했습니다.\n");
    poll_state = {};
}

void show_notice(Client* client) {
    if (!notice.active) send_to(client, "NOTICE 현재 등록된 공지가 없습니다.\n");
    else send_to(client, "NOTICE [공지 " + notice.time + "] " + notice.text +
                 " (작성자: " + notice.author + ")\n");
}

bool notice_wait(Client* client) {
    const auto now = std::chrono::steady_clock::now();
    if (client->last_notice_action.time_since_epoch().count() != 0 &&
        now - client->last_notice_action < std::chrono::seconds(5)) {
        error(client, "공지는 5초 후 다시 변경할 수 있습니다."); return true;
    }
    client->last_notice_action = now;
    return false;
}

/*
 * [공동 공지]
 * SHOW는 현재 공지 확인, SET은 등록·교체, CLEAR는 해제, ACK는 읽음 표시,
 * STATUS는 접속자별 확인 여부 조회이다. 누구나 SET과 CLEAR를 사용할 수
 * 있으므로 변경자 이름을 전체에 알리고 5초 제한으로 연속 장난을 완화한다.
 * 새 공지가 등록되면 이전 확인 목록은 비워 새 내용의 확인 상태를 다시 받는다.
 */
void notice_action(Client* client, const std::string& action, const std::string& value = "") {
    if (action == "SHOW") { show_notice(client); return; }
    if (action == "SET") {
        const std::string text = clean(value);
        if (text.empty() || utf8_count(text) > 100) { error(client, "공지는 1~100자로 입력하세요."); return; }
        if (notice_wait(client)) return;
        const bool replacing = notice.active; const std::string old = notice.author;
        notice.active = true; notice.text = text; notice.author = client->nickname;
        notice.time = clock_text(); notice.acknowledgers.clear();
        if (replacing) broadcast_system("SYS [공지 변경] " + client->nickname + "님이 " + old + "님의 공지를 교체했습니다.\n");
        broadcast_system("NOTICE [공지 " + notice.time + "] " + text + " (작성자: " + client->nickname + ")\n");
    } else if (action == "CLEAR") {
        if (!notice.active) { error(client, "내릴 공지가 없습니다."); return; }
        if (notice_wait(client)) return;
        notice = {}; broadcast_system("SYS [공지 해제] " + client->nickname + "님이 공지를 내렸습니다.\n");
    } else if (action == "ACK") {
        if (!notice.active) { error(client, "확인할 공지가 없습니다."); return; }
        if (!notice.acknowledgers.insert(lower(client->nickname)).second) {
            error(client, "이미 현재 공지를 확인했습니다."); return;
        }
        broadcast_system("SYS [공지 확인] " + client->nickname + "님이 공지를 확인했습니다. (" +
                         std::to_string(notice.acknowledgers.size()) + "/" + std::to_string(clients.size()) + ")\n");
    } else if (action == "STATUS") {
        if (!notice.active) { error(client, "현재 공지가 없습니다."); return; }
        std::string yes, no;
        for (Client* current : clients) {
            std::string& out = notice.acknowledgers.count(lower(current->nickname)) ? yes : no;
            if (!out.empty()) out += ", ";
            out += current->nickname;
        }
        send_to(client, "NOTICE 확인: " + (yes.empty() ? "없음" : yes) + "\n");
        send_to(client, "NOTICE 미확인: " + (no.empty() ? "없음" : no) + "\n");
    }
}

/*
 * [개인 음소거]
 * /mute는 현재 접속 중인 상대를 자신의 muted 목록에 추가하고 /unmute는
 * 제거한다. 자기 자신은 음소거할 수 없다. 이 목록은 개인에게만 보이며
 * 연결이 끝나면 Client와 함께 삭제된다.
 */
void mute_user(Client* client, const std::string& name, bool add) {
    const std::string key = lower(name);
    if (key.empty() || key == lower(client->nickname)) { error(client, "자신은 음소거할 수 없습니다."); return; }
    if (add) {
        Client* target = find_client(name);
        if (!target) { error(client, "현재 접속 중인 사용자를 찾을 수 없습니다."); return; }
        client->muted.insert(key); send_to(client, "SYS " + target->nickname + "님을 음소거했습니다.\n");
    } else if (!client->muted.erase(key)) error(client, "음소거 목록에 없는 사용자입니다.");
    else send_to(client, "SYS " + name + "님의 음소거를 해제했습니다.\n");
}

void mute_list(Client* client) {
    if (client->muted.empty()) { send_to(client, "SYS 음소거한 사용자가 없습니다.\n"); return; }
    std::string value;
    for (const std::string& key : client->muted) {
        if (!value.empty()) value += ", ";
        const auto it = profiles.find(key); value += it == profiles.end() ? key : it->second.name;
    }
    send_to(client, "SYS 음소거 목록: " + value + "\n");
}

/*
 * [집중 모드 시작]
 * 1~120분 동안 일반 공개 메시지와 ASCII 스탬프를 화면에서 숨긴다. 일반
 * 메시지는 최대 100개까지 개인 missed 목록에 보관한다. 공지, 귓속말,
 * 직접 호출은 긴급할 수 있어 집중 모드와 관계없이 바로 보여 준다.
 */
void focus_start(Client* client, int minutes) {
    if (minutes < 1 || minutes > 120) { error(client, "집중 시간은 1~120분으로 입력하세요."); return; }
    client->focus_active = true;
    client->focus_until = std::chrono::steady_clock::now() + std::chrono::minutes(minutes);
    client->missed.clear();
    send_to(client, "FOCUS " + std::to_string(minutes) +
            "분 집중 모드를 시작합니다. 공지·귓속말·호출은 계속 표시됩니다.\n");
}

void focus_stop(Client* client) {
    if (!client->focus_active) { error(client, "현재 집중 모드가 아닙니다."); return; }
    client->focus_active = false;
    send_to(client, "FOCUS 집중 모드를 종료했습니다. 놓친 메시지: " +
            std::to_string(client->missed.size()) + "개 (/catchup으로 확인)\n");
}

/* /catchup은 집중 중 보관된 메시지를 시간 순서대로 보여 준 뒤 중복 방지를 위해 비운다. */
void catchup(Client* client) {
    if (client->missed.empty()) { send_to(client, "FOCUS 놓친 메시지가 없습니다.\n"); return; }
    send_to(client, "FOCUS ========== 놓친 메시지 " + std::to_string(client->missed.size()) + "개 ==========\n");
    for (const std::string& packet : client->missed) send_to(client, packet + "\n");
    send_to(client, "FOCUS ========================================\n");
    client->missed.clear();
}

/*
 * [예약 메시지 등록]
 * /later 10m 내용처럼 분 단위 시간과 본문을 분리한다. 너무 먼 예약이 서버에
 * 계속 쌓이지 않도록 1~60분만 허용하며, 예약 번호를 발급해 목록 확인과
 * 취소에 사용한다. 예약은 서버 메모리에만 존재하므로 재시작 시 초기화된다.
 */
void schedule_add(Client* client, const std::string& argument) {
    const std::size_t space = argument.find(' ');
    if (space == std::string::npos) { error(client, "사용법: /later 10m 메시지"); return; }
    std::string duration = argument.substr(0, space);
    if (!duration.empty() && duration.back() == 'm') duration.pop_back();
    int minutes = 0; const std::string text = clean(argument.substr(space + 1));
    if (!parse_number(duration, minutes) || minutes < 1 || minutes > 60 || text.empty()) {
        error(client, "예약 시간은 1~60분이고 메시지는 비어 있을 수 없습니다."); return;
    }
    const auto due = std::chrono::system_clock::now() + std::chrono::minutes(minutes);
    const int id = next_schedule_id++;
    schedules.push_back({id, client->nickname, text, due});
    send_to(client, "SYS 예약 #" + std::to_string(id) + "을 등록했습니다. 전송 시각: " + time_text(due) + "\n");
}

void schedule_list(Client* client) {
    bool found = false;
    for (const Scheduled& item : schedules) if (lower(item.author) == lower(client->nickname)) {
        found = true; send_to(client, "SYS [예약 #" + std::to_string(item.id) + "] " +
                              time_text(item.due) + " - " + item.text + "\n");
    }
    if (!found) send_to(client, "SYS 등록한 예약 메시지가 없습니다.\n");
}

/* 예약 번호가 같아도 작성자 본인만 자신의 예약 메시지를 취소할 수 있다. */
void schedule_cancel(Client* client, int id) {
    for (auto it = schedules.begin(); it != schedules.end(); ++it) {
        if (it->id == id && lower(it->author) == lower(client->nickname)) {
            schedules.erase(it); send_to(client, "SYS 예약 #" + std::to_string(id) + "을 취소했습니다.\n"); return;
        }
    }
    error(client, "취소할 수 있는 예약 메시지를 찾지 못했습니다.");
}

/*
 * [답장과 질문 답변]
 * /reply 번호 내용으로 원문과 새 메시지를 연결한다. 일반 글에 답하면 일반
 * 답장이 되고, /q로 생성된 질문(Q#)에 답하면 칭찬할 수 있는 공식 답변(A#)이
 * 된다. 삭제된 글과 가려진 글에는 답장할 수 없어 잘못된 연결을 방지한다.
 */
void reply(Client* client, const std::string& argument) {
    const std::size_t space = argument.find(' '); int id = 0;
    if (space == std::string::npos || !parse_number(argument.substr(0, space), id)) {
        error(client, "사용법: /reply 메시지번호 답장내용"); return;
    }
    const std::string text = clean(argument.substr(space + 1));
    Message* target = find_message(id);
    if (!target || target->deleted || target->type == MessageType::SPOILER || text.empty()) {
        error(client, "답장할 수 있는 메시지를 찾지 못했습니다."); return;
    }
    Message& message = add_message(target->type == MessageType::QUESTION ? MessageType::ANSWER
                                                                         : MessageType::PUBLIC_MESSAGE,
                                   client->nickname, text, id);
    publish(message);
}

/* 삭제되지 않은 공식 답변만 세어 질문 목록에 현재 참여 정도를 보여 준다. */
int answer_count(int question_id) {
    int count = 0;
    for (const Message& message : messages)
        if (!message.deleted && message.type == MessageType::ANSWER &&
            message.reference_id == question_id) ++count;
    return count;
}

/*
 * [미해결 질문 목록]
 * /questions는 praised_answer_id가 없는 질문만, /questions all은 해결 여부와
 * 관계없이 모든 질문을 보여 준다. 각 항목에 작성자·시각·답변 수를 함께
 * 표시해 사용자가 답변이 시급한 질문을 판단할 수 있게 하였다. 해결 상태는
 * 별도로 중복 저장하지 않고 칭찬된 답변 번호로 계산하여 상태 불일치를 막는다.
 */
void question_list(Client* client, bool include_resolved) {
    send_to(client, std::string("QUESTIONS ========== ") +
            (include_resolved ? "전체 질문" : "미해결 질문") + " ==========\n");
    int count = 0;
    for (const Message& question : messages) {
        if (question.deleted || question.type != MessageType::QUESTION) continue;
        const bool resolved = question.praised_answer_id != 0;
        if (!include_resolved && resolved) continue;
        ++count;
        const std::string state = resolved
            ? "해결됨: A#" + std::to_string(question.praised_answer_id) : "미해결";
        send_to(client, "QUESTIONS [" + state + "][Q#" + std::to_string(question.id) +
                "][" + question.time + "][" + shown_author(question) + "] " + question.text +
                " (답변 " + std::to_string(answer_count(question.id)) + "개)\n");
    }
    if (count == 0)
        send_to(client, include_resolved ? "QUESTIONS 등록된 질문이 없습니다.\n"
                                         : "QUESTIONS 모든 질문이 해결되었습니다.\n");
    send_to(client, "QUESTIONS 상세 보기: /question 질문번호\n");
    send_to(client, "QUESTIONS ========================================\n");
}

/*
 * [질문 상세 보기]
 * 질문 하나와 그 질문을 직접 참조하는 답변들을 시간 순서대로 묶어 보여 준다.
 * 채택된 답변에는 '[채택]'을 붙여 질문자가 인정한 해결책을 바로 찾게 한다.
 * 일반 답장이나 다른 질문의 답변은 포함하지 않아 대화 맥락이 섞이지 않는다.
 */
void question_detail(Client* client, int id) {
    Message* question = find_message(id);
    if (!question || question->deleted || question->type != MessageType::QUESTION) {
        error(client, "확인할 수 있는 질문을 찾지 못했습니다."); return;
    }
    const bool resolved = question->praised_answer_id != 0;
    send_to(client, "QUESTIONS ========== Q#" + std::to_string(id) + " 상세 ==========\n");
    send_to(client, "QUESTIONS [" + std::string(resolved ? "해결됨" : "미해결") +
            "][" + question->time + "][" + shown_author(*question) + "] " + question->text + "\n");
    int count = 0;
    for (const Message& answer : messages) {
        if (answer.deleted || answer.type != MessageType::ANSWER || answer.reference_id != id) continue;
        ++count;
        const std::string selected = question->praised_answer_id == answer.id ? "[채택]" : "";
        send_to(client, "QUESTIONS   " + selected + "[A#" + std::to_string(answer.id) +
                "][" + answer.time + "][" + answer.author + "] " + answer.text + "\n");
    }
    if (count == 0) send_to(client, "QUESTIONS 아직 등록된 답변이 없습니다.\n");
    send_to(client, "QUESTIONS 답변하기: /reply " + std::to_string(id) + " 답변내용\n");
    send_to(client, "QUESTIONS ========================================\n");
}

/*
 * [답변 칭찬]
 * 답변이 연결된 질문의 작성자만 /praise A번호를 실행할 수 있다. 질문마다
 * 한 답변만 선택할 수 있고 자기 답변 칭찬은 금지한다. 조건을 만족하면
 * 답변자에게 1점을 지급하며 점수 구간이 바뀌면 새 칭호를 전체에 알린다.
 */
void praise(Client* client, int id) {
    Message* answer = find_message(id);
    if (!answer || answer->deleted || answer->type != MessageType::ANSWER) {
        error(client, "칭찬할 수 있는 답변을 찾지 못했습니다."); return;
    }
    Message* question = find_message(answer->reference_id);
    if (!question || question->deleted || question->type != MessageType::QUESTION) {
        error(client, "연결된 질문을 찾지 못했습니다."); return;
    }
    if (lower(question->author) != lower(client->nickname)) {
        error(client, "질문을 작성한 사용자만 답변을 칭찬할 수 있습니다."); return;
    }
    if (lower(answer->author) == lower(client->nickname)) { error(client, "자신의 답변은 칭찬할 수 없습니다."); return; }
    if (question->praised_answer_id) { error(client, "이 질문에서는 이미 한 답변을 칭찬했습니다."); return; }
    Profile& profile = profiles[lower(answer->author)]; const std::string old = title(profile.points);
    ++profile.points; question->praised_answer_id = answer->id;
    const std::string questioner = question->anonymous ? "익명 질문자" : client->nickname;
    broadcast_system("POINT " + questioner + "님이 " + answer->author + "님의 A#" +
                     std::to_string(id) + " 답변을 칭찬했습니다. 현재 " +
                     std::to_string(profile.points) + "포인트\n");
    if (old != title(profile.points))
        broadcast_system("POINT " + answer->author + "님의 칭호가 '" + old + "'에서 '" +
                         title(profile.points) + "'로 변경되었습니다!\n");
}

std::string revoke(Message& message) {
    Message *answer = nullptr, *question = nullptr;
    if (message.type == MessageType::QUESTION && message.praised_answer_id) {
        question = &message; answer = find_message(message.praised_answer_id);
    } else if (message.type == MessageType::ANSWER) {
        question = find_message(message.reference_id);
        if (question && question->praised_answer_id == message.id) answer = &message;
    }
    if (!answer || !question) return "";
    Profile& profile = profiles[lower(answer->author)]; if (profile.points) --profile.points;
    question->praised_answer_id = 0; return answer->author;
}

/*
 * [메시지 수정]
 * 작성자 본인의 삭제되지 않은 메시지만 수정할 수 있으며 서버 실행 중에는
 * 시간제한을 두지 않는다. 터미널의 과거 출력은 지울 수 없으므로 같은 번호와
 * '[수정됨]' 표시가 붙은 내용을 다시 전송해 어느 기록이 최신인지 알려 준다.
 */
void edit_message(Client* client, const std::string& argument) {
    const std::size_t space = argument.find(' '); int id = 0;
    if (space == std::string::npos || !parse_number(argument.substr(0, space), id)) {
        error(client, "사용법: /edit 메시지번호 수정내용"); return;
    }
    Message* message = find_message(id); const std::string text = clean(argument.substr(space + 1));
    if (!message || message->deleted || lower(message->author) != lower(client->nickname) || text.empty()) {
        error(client, "수정할 수 있는 본인 메시지를 찾지 못했습니다."); return;
    }
    message->text = text; message->edited = true;
    if (message->type == MessageType::SPOILER) {
        const std::string normal = "SPOILER [#" + std::to_string(id) +
            " 수정됨] 가려진 메시지가 수정되었습니다. /reveal " + std::to_string(id) + "\n";
        broadcast_user(client->nickname, "", normal, "", self_packet(normal));
    } else publish(*message);
}

/*
 * [메시지 삭제]
 * 실제 벡터에서 제거하지 않고 deleted 상태로 바꾸어 기존 번호와 답장 관계를
 * 안전하게 유지한다. 칭찬 포인트가 연결된 질문이나 답변을 삭제하면 지급된
 * 1점을 회수하여 존재하지 않는 답변으로 점수를 유지하는 문제를 막는다.
 */
void delete_message(Client* client, int id) {
    Message* message = find_message(id);
    if (!message || message->deleted || lower(message->author) != lower(client->nickname)) {
        error(client, "삭제할 수 있는 본인 메시지를 찾지 못했습니다."); return;
    }
    const std::string lost = revoke(*message); message->deleted = true; message->text.clear();
    const std::string deleter = is_anonymous_question(*message) ? "익명 질문자" : client->nickname;
    broadcast_user(client->nickname, "", "SYS [#" + std::to_string(id) + " 삭제됨] " +
                   deleter + "님이 메시지를 삭제했습니다.\n");
    if (!lost.empty()) broadcast_system("POINT 칭찬받은 답변이 삭제되어 " + lost + "님의 포인트 1점이 회수되었습니다.\n");
}

/*
 * [개인 보관함]
 * /save 번호는 공개 메시지 번호를 개인 saved 목록에 담는다. 같은 메시지는
 * 중복 저장하지 않고, 원치 않는 내용이 뜻밖에 보이지 않도록 가려진 메시지는
 * 보관할 수 없다. 보관함은 재접속 후까지 남는 영구 저장 기능이 아니다.
 */
void save_message(Client* client, int id) {
    Message* message = find_message(id);
    if (!message || message->deleted || message->type == MessageType::SPOILER) {
        error(client, "보관할 수 있는 공개 메시지를 찾지 못했습니다."); return;
    }
    if (std::find(client->saved.begin(), client->saved.end(), id) != client->saved.end()) {
        error(client, "이미 보관한 메시지입니다."); return;
    }
    client->saved.push_back(id); send_to(client, "SAVED #" + std::to_string(id) + " 메시지를 보관했습니다.\n");
}

void unsave(Client* client, int id) {
    const auto it = std::find(client->saved.begin(), client->saved.end(), id);
    if (it == client->saved.end()) { error(client, "보관함에 없는 메시지입니다."); return; }
    client->saved.erase(it); send_to(client, "SAVED #" + std::to_string(id) + " 메시지를 제거했습니다.\n");
}

void saved_list(Client* client) {
    send_to(client, "SAVED ========== 개인 메시지 보관함 ==========\n"); bool any = false;
    for (int id : client->saved) {
        Message* message = find_message(id); if (!message || message->deleted) continue;
        any = true; std::string packet = message_packet(*message, false);
        send_to(client, "SAVED " + packet.substr(packet.find(' ') + 1));
    }
    if (!any) send_to(client, "SAVED 보관한 메시지가 없습니다.\n");
    send_to(client, "SAVED ========================================\n");
}

/*
 * [선택 공개 메시지]
 * /spoiler로 받은 실제 내용은 서버 메시지 목록에 보관하되 전체에는 번호와
 * 작성자만 알린다. 내용을 원하는 사용자가 /reveal 번호를 실행했을 때 그
 * 사용자 한 명에게만 본문을 보낸다. 음소거한 작성자의 내용은 열 수 없다.
 */
void spoiler(Client* client, const std::string& value) {
    const std::string text = clean(value); if (text.empty()) { error(client, "가릴 내용을 입력하세요."); return; }
    Message& message = add_message(MessageType::SPOILER, client->nickname, text);
    const std::string normal = "SPOILER [#" + std::to_string(message.id) + "][" +
        message.time + "] " + client->nickname +
        "님이 가려진 메시지를 보냈습니다. 확인: /reveal " + std::to_string(message.id) + "\n";
    broadcast_user(client->nickname, "", normal, "", self_packet(normal));
}

void reveal(Client* client, int id) {
    Message* message = find_message(id);
    if (!message || message->deleted || message->type != MessageType::SPOILER) {
        error(client, "공개할 수 있는 가려진 메시지를 찾지 못했습니다."); return;
    }
    if (is_muted(client, message->author)) { error(client, "음소거한 사용자의 메시지는 공개할 수 없습니다."); return; }
    send_to(client, "REVEAL [가려진 메시지 #" + std::to_string(id) + "][" +
            message->author + "] " + message->text + "\n");
}

/* /points는 요청자 자신의 현재 누적 점수와 점수 구간에 맞는 칭호를 보여 준다. */
void points(Client* client) {
    const int value = profiles[lower(client->nickname)].points;
    send_to(client, "POINT 칭호: " + title(value) + " / 포인트: " + std::to_string(value) + "점\n");
}

/* /rank는 점수가 높은 순, 동점이면 이름순으로 정렬한 상위 10명을 보여 준다. */
void rank(Client* client) {
    std::vector<Profile> list; for (const auto& item : profiles) list.push_back(item.second);
    std::sort(list.begin(), list.end(), [](const Profile& a, const Profile& b) {
        return a.points != b.points ? a.points > b.points : a.name < b.name;
    });
    send_to(client, "RANK ========== 답변 포인트 순위 ==========\n");
    for (std::size_t i = 0; i < list.size() && i < 10; ++i)
        send_to(client, "RANK " + std::to_string(i + 1) + ". " + list[i].name + " - " +
                std::to_string(list[i].points) + "점 [" + title(list[i].points) + "]\n");
    send_to(client, "RANK ======================================\n");
}

/* 검색 결과 한 줄에서도 질문·답변·일반 메시지의 번호 관계를 구분해 보여 준다. */
std::string search_result_line(const Message& message) {
    std::string label;
    if (message.type == MessageType::QUESTION)
        label = message.anonymous ? "[익명 Q#" + std::to_string(message.id) + "]"
                                  : "[Q#" + std::to_string(message.id) + "]";
    else if (message.type == MessageType::ANSWER)
        label = "[A#" + std::to_string(message.id) + " -> Q#" +
                std::to_string(message.reference_id) + "]";
    else if (message.reference_id != 0)
        label = "[#" + std::to_string(message.id) + " -> #" +
                std::to_string(message.reference_id) + "]";
    else label = "[#" + std::to_string(message.id) + "]";
    if (message.edited) label += "[수정됨]";
    return "SEARCH " + label + "[" + message.time + "][" + shown_author(message) +
           "] " + message.text + "\n";
}

/*
 * [채팅 검색]
 * 기본 입력은 본문 키워드, 'user 닉네임'은 작성자, 'recent 개수'는 최근
 * 메시지를 찾는다. 결과가 화면을 가득 채우지 않도록 키워드·작성자 검색은
 * 최근 30개, recent는 1~50개로 제한한다. 삭제 글과 선택 공개 메시지는
 * 검색하지 않으며 개인 음소거도 적용한다. 익명 질문은 실제 작성자 이름으로
 * 찾을 수 없고 'user 익명'으로만 찾을 수 있어 검색이 신원을 누설하지 않는다.
 */
void search_messages(Client* client, const std::string& argument) {
    const std::string query = clean(argument);
    if (query.empty()) { error(client, "사용법: /search 키워드 | user 닉네임 | recent 개수"); return; }

    enum class SearchMode { KEYWORD, USER, RECENT };
    SearchMode mode = SearchMode::KEYWORD;
    std::string value = query;
    int limit = 30;
    if (starts_with(query, "user ")) {
        mode = SearchMode::USER; value = clean(query.substr(5));
        if (value.empty()) { error(client, "사용법: /search user 닉네임"); return; }
    } else if (starts_with(query, "recent ")) {
        mode = SearchMode::RECENT;
        if (!parse_number(trim(query.substr(7)), limit) || limit < 1 || limit > 50) {
            error(client, "최근 메시지 개수는 1~50으로 입력하세요."); return;
        }
    } else if (utf8_count(value) > 50) {
        error(client, "검색어는 50자 이하로 입력하세요."); return;
    }

    std::vector<const Message*> result;
    const std::string key = lower(value);
    for (auto it = messages.rbegin(); it != messages.rend(); ++it) {
        const Message& message = *it;
        if (message.deleted || message.type == MessageType::SPOILER ||
            is_muted(client, message.author)) continue;
        bool matched = mode == SearchMode::RECENT;
        if (mode == SearchMode::KEYWORD) matched = lower(message.text).find(key) != std::string::npos;
        else if (mode == SearchMode::USER) {
            if (is_anonymous_question(message)) matched = key == "익명" || key == "익명 질문자";
            else matched = lower(message.author) == key;
        }
        if (!matched) continue;
        result.push_back(&message);
        if (static_cast<int>(result.size()) >= limit) break;
    }
    std::reverse(result.begin(), result.end());
    send_to(client, "SEARCH ========== 검색 결과 " + std::to_string(result.size()) + "개 ==========" + "\n");
    for (const Message* message : result) send_to(client, search_result_line(*message));
    if (result.empty()) send_to(client, "SEARCH 조건에 맞는 메시지가 없습니다.\n");
    send_to(client, "SEARCH ========================================\n");
}

/*
 * [협업 활동 요약]
 * /recap은 서버가 이미 가진 상태를 통계로 정리한다. 삭제된 메시지는 집계에서
 * 제외하고 질문의 칭찬 답변 유무로 해결률을 계산한다. 포인트가 가장 높은
 * 사용자를 대표 도움 사용자로 보여 주되 모두 0점이면 경쟁 순위를 만들지
 * 않는다. 미해결 질문 번호와 현재 공지도 함께 제공해 다음 행동으로 이어지게 한다.
 */
void recap(Client* client) {
    int public_count = 0, question_count = 0, answer_count_value = 0;
    int spoiler_count = 0, resolved_count = 0, active_points = 0;
    std::vector<int> unresolved;
    for (const Message& message : messages) {
        if (message.deleted) continue;
        if (message.type == MessageType::PUBLIC_MESSAGE) ++public_count;
        else if (message.type == MessageType::QUESTION) {
            ++question_count;
            if (message.praised_answer_id) ++resolved_count;
            else unresolved.push_back(message.id);
        } else if (message.type == MessageType::ANSWER) ++answer_count_value;
        else if (message.type == MessageType::SPOILER) ++spoiler_count;
    }
    const Profile* helper = nullptr;
    for (const auto& item : profiles) {
        active_points += item.second.points;
        if (item.second.points > 0 && (!helper || item.second.points > helper->points ||
            (item.second.points == helper->points && item.second.name < helper->name)))
            helper = &item.second;
    }
    std::string unresolved_text;
    for (std::size_t i = 0; i < unresolved.size() && i < 10; ++i) {
        if (!unresolved_text.empty()) unresolved_text += ", ";
        unresolved_text += "Q#" + std::to_string(unresolved[i]);
    }
    if (unresolved.size() > 10) unresolved_text += " 외 " + std::to_string(unresolved.size() - 10) + "개";

    send_to(client, "RECAP ========== 현재 협업 활동 요약 ==========\n");
    send_to(client, "RECAP 현재 접속자: " + std::to_string(clients.size()) +
            "명 / 세션 참여자: " + std::to_string(profiles.size()) + "명\n");
    send_to(client, "RECAP 일반 메시지: " + std::to_string(public_count) +
            "개 / 선택 공개: " + std::to_string(spoiler_count) + "개\n");
    send_to(client, "RECAP 질문: " + std::to_string(question_count) + "개 (해결 " +
            std::to_string(resolved_count) + " / 미해결 " +
            std::to_string(question_count - resolved_count) + ")\n");
    send_to(client, "RECAP 답변: " + std::to_string(answer_count_value) +
            "개 / 현재 유효한 칭찬: " + std::to_string(active_points) + "개\n");
    send_to(client, "RECAP 생성된 투표: " + std::to_string(next_poll_id - 1) + "개\n");
    send_to(client, "RECAP 대표 도움 사용자: " +
            (helper ? helper->name + " (" + std::to_string(helper->points) + "포인트)" : "아직 없음") + "\n");
    send_to(client, "RECAP 미해결 질문: " + (unresolved_text.empty() ? "없음" : unresolved_text) + "\n");
    send_to(client, "RECAP 현재 공지: " + (notice.active ? notice.text + " (작성자: " +
            notice.author + ")" : "없음") + "\n");
    send_to(client, "RECAP ========================================\n");
}

/* 클라이언트의 기능 요청을 구분하여 해당 처리 함수로 연결하고 오류를 사용자에게 돌려준다. */
void command(Client* c, const std::string& line, bool& quit) {
    auto after = [&](const std::string& prefix) { return line.substr(prefix.size()); };
    if (line == "CMD WHO") send_users(c);
    else if (starts_with(line,"CMD WHISPER ")) whisper(c,after("CMD WHISPER "));
    else if (starts_with(line,"CMD ART ")) send_art(c,trim(after("CMD ART ")));
    else if (starts_with(line,"CMD POLL CREATE ")) create_poll(c,after("CMD POLL CREATE "));
    else if (line == "CMD POLL RESULT") poll_result(c);
    else if (line == "CMD POLL CLOSE") close_poll(c);
    else if (starts_with(line,"CMD VOTE ")) vote(c,trim(after("CMD VOTE ")));
    else if (starts_with(line,"CMD REPLY ")) reply(c,after("CMD REPLY "));
    else if (starts_with(line,"CMD NOTIFY ")) {
        const std::string value=trim(after("CMD NOTIFY "));
        if(value!="ON"&&value!="OFF") error(c,"사용법: /notify on 또는 /notify off");
        else { c->notify_enabled=value=="ON"; send_to(c,"SYS 호출 알림을 "+std::string(c->notify_enabled?"켰습니다.":"껐습니다.")+"\n"); }
    } else if (starts_with(line,"CMD AWAY ")) {
        const std::string reason=clean(after("CMD AWAY "));
        if(reason.empty()||utf8_count(reason)>50) error(c,"자리 비움 사유는 1~50자로 입력하세요.");
        else { c->away_reason=reason; broadcast_system("SYS "+c->nickname+"님이 자리 비움 상태입니다: "+reason+"\n"); }
    } else if (line=="CMD BACK") {
        if(c->away_reason.empty()) error(c,"현재 자리 비움 상태가 아닙니다.");
        else { c->away_reason.clear(); broadcast_system("SYS "+c->nickname+"님이 돌아왔습니다.\n"); }
    } else if (starts_with(line,"CMD MUTE ")) mute_user(c,trim(after("CMD MUTE ")),true);
    else if (starts_with(line,"CMD UNMUTE ")) mute_user(c,trim(after("CMD UNMUTE ")),false);
    else if (line=="CMD MUTE_LIST") mute_list(c);
    else if (line=="CMD NOTICE SHOW") notice_action(c,"SHOW");
    else if (line=="CMD NOTICE CLEAR") notice_action(c,"CLEAR");
    else if (line=="CMD NOTICE ACK") notice_action(c,"ACK");
    else if (line=="CMD NOTICE STATUS") notice_action(c,"STATUS");
    else if (starts_with(line,"CMD NOTICE SET ")) notice_action(c,"SET",after("CMD NOTICE SET "));
    else if (starts_with(line,"CMD FOCUS START ")) { int n=0; parse_number(trim(after("CMD FOCUS START ")),n); focus_start(c,n); }
    else if (line=="CMD FOCUS STOP") focus_stop(c);
    else if (line=="CMD CATCHUP") catchup(c);
    else if (starts_with(line,"CMD LATER ADD ")) schedule_add(c,after("CMD LATER ADD "));
    else if (line=="CMD LATER LIST") schedule_list(c);
    else if (starts_with(line,"CMD LATER CANCEL ")) { int id=0; if(!parse_number(trim(after("CMD LATER CANCEL ")),id))id=-1; schedule_cancel(c,id); }
    else if (starts_with(line,"CMD EDIT ")) edit_message(c,after("CMD EDIT "));
    else if (starts_with(line,"CMD DELETE ")) { int id=0;if(!parse_number(trim(after("CMD DELETE ")),id))id=-1;delete_message(c,id); }
    else if (starts_with(line,"CMD SAVE ")) { int id=0;if(!parse_number(trim(after("CMD SAVE ")),id))id=-1;save_message(c,id); }
    else if (line=="CMD SAVED") saved_list(c);
    else if (starts_with(line,"CMD UNSAVE ")) { int id=0;if(!parse_number(trim(after("CMD UNSAVE ")),id))id=-1;unsave(c,id); }
    else if (starts_with(line,"CMD SPOILER ")) spoiler(c,after("CMD SPOILER "));
    else if (starts_with(line,"CMD REVEAL ")) { int id=0;if(!parse_number(trim(after("CMD REVEAL ")),id))id=-1;reveal(c,id); }
    else if (starts_with(line,"CMD SEARCH ")) search_messages(c,after("CMD SEARCH "));
    else if (line=="CMD RECAP") recap(c);
    else if (starts_with(line,"CMD ANON_QUESTION ")) {
        const std::string text=clean(after("CMD ANON_QUESTION "));
        if(text.empty()) error(c,"익명 질문 내용을 입력하세요.");
        else { Message& m=add_message(MessageType::QUESTION,c->nickname,text,0,true);publish(m); }
    }
    else if (starts_with(line,"CMD QUESTION ")) {
        const std::string text=clean(after("CMD QUESTION "));
        if(text.empty()) error(c,"질문 내용을 입력하세요."); else { Message& m=add_message(MessageType::QUESTION,c->nickname,text);publish(m); }
    } else if (line=="CMD QUESTIONS OPEN") question_list(c,false);
    else if (line=="CMD QUESTIONS ALL") question_list(c,true);
    else if (starts_with(line,"CMD QUESTION_DETAIL ")) {
        int id=0;if(!parse_number(trim(after("CMD QUESTION_DETAIL ")),id))id=-1;question_detail(c,id);
    } else if (starts_with(line,"CMD PRAISE ")) { int id=0;if(!parse_number(trim(after("CMD PRAISE ")),id))id=-1;praise(c,id); }
    else if (line=="CMD POINTS") points(c);
    else if (line=="CMD RANK") rank(c);
    else if (line=="CMD QUIT") { send_to(c,"BYE 채팅을 종료합니다.\n");quit=true; }
    else error(c,"알 수 없는 요청입니다. /help를 확인하세요.");
}

/*
 * [예약·집중 시간 관리 스레드]
 * 0.2초마다 집중 모드 종료 시각과 예약 메시지 전송 시각을 확인한다. 이 작업을
 * 별도 스레드가 담당하므로 사용자의 입력이 없어도 시간이 되면 자동 실행된다.
 * 공유 목록을 읽고 바꾸는 동안 Lock을 사용해 접속자 스레드와의 충돌을 막는다.
 */
void* scheduler(void*) {
    while(true) {
        usleep(200000);
        Lock lock;
        for(Client* client:clients) focusing(client);
        const auto now=std::chrono::system_clock::now();
        for(std::size_t i=0;i<schedules.size();) {
            if(schedules[i].due>now){++i;continue;}
            const Scheduled item=schedules[i];schedules.erase(schedules.begin()+i);
            broadcast_system("SYS [예약 메시지 #"+std::to_string(item.id)+"] "+item.author+"님이 예약한 메시지입니다.\n");
            Message& m=add_message(MessageType::PUBLIC_MESSAGE,item.author,item.text);publish(m);
        }
    }
    return nullptr;
}

/*
 * [접속자 전용 스레드]
 * 새 연결마다 하나씩 실행된다. 먼저 닉네임 형식·중복·서버 정원을 확인하고,
 * 성공하면 입장 알림과 현재 공지를 제공한다. 이후 일반 메시지와 명령을
 * 반복 처리하며 /quit, 창 종료, 네트워크 오류 모두 같은 정리 과정으로 보낸다.
 * 마지막에는 접속자 목록에서 제거하고 실제 접속 시간을 포함한 퇴장 알림을
 * 전체에 전송하여 다른 사용자가 대화 상대의 상태를 정확히 알 수 있게 한다.
 */
void* handle_client(void* data) {
    Client* c=static_cast<Client*>(data);LineReader reader;std::string line;
    ReadResult rr=reader.next(c->socket,line);
    if(rr!=ReadResult::LINE||!starts_with(line,"NICK ")){
        send_all(c->socket,"ERR 첫 요청으로 닉네임을 등록해야 합니다.\n");close(c->socket);delete c;return nullptr;
    }
    const std::string nickname=clean(line.substr(5));std::string reason;
    if(!valid_nickname(nickname,reason)){send_all(c->socket,"ERR "+reason+"\n");close(c->socket);delete c;return nullptr;}
    {
        Lock lock;
        if(clients.size()>=MAX_CLIENTS||find_client(nickname)){
            send_all(c->socket,clients.size()>=MAX_CLIENTS?"ERR 서버 정원이 가득 찼습니다.\n":"ERR 이미 사용 중인 닉네임입니다.\n");
            close(c->socket);delete c;return nullptr;
        }
        c->nickname=nickname;c->joined_at=std::chrono::steady_clock::now();clients.push_back(c);
        Profile& profile=profiles[lower(nickname)];if(profile.name.empty())profile.name=nickname;
        send_to(c,"OK NICK "+nickname+"\n");
        broadcast_system("SYS ["+clock_text()+"] "+nickname+"님이 입장했습니다.\n");
        if(notice.active)show_notice(c);
    }
    bool quit=false;
    while(!quit){
        rr=reader.next(c->socket,line);if(rr!=ReadResult::LINE)break;
        Lock lock;
        if(starts_with(line,"MSG ")){
            const std::string text=clean(line.substr(4));
            if(text.empty())error(c,"빈 메시지는 보낼 수 없습니다.");
            else if(text.size()>MAX_TEXT)error(c,"메시지가 너무 깁니다.");
            else{Message& m=add_message(MessageType::PUBLIC_MESSAGE,c->nickname,text);publish(m);}
        }else if(starts_with(line,"CMD "))command(c,line,quit);else error(c,"올바르지 않은 요청입니다.");
    }
    {
        Lock lock;const std::string name=c->nickname,duration=connected_time(c);
        const auto it=std::find(clients.begin(),clients.end(),c);if(it!=clients.end())clients.erase(it);
        broadcast_system("SYS ["+clock_text()+"] "+name+"님이 퇴장했습니다. (접속 시간: "+duration+")\n");
    }
    shutdown(c->socket,SHUT_RDWR);close(c->socket);delete c;return nullptr;
}

void fatal(const char* message){std::perror(message);std::exit(EXIT_FAILURE);}

}  // namespace

int main(int argc,char* argv[]){
    if(argc!=2){std::fprintf(stderr,"사용법: %s <port>\n",argv[0]);return EXIT_FAILURE;}
    char* end=nullptr;const long port=std::strtol(argv[1],&end,10);
    if(*argv[1]=='\0'||*end!='\0'||port<1||port>65535){std::fprintf(stderr,"포트 번호는 1~65535 범위여야 합니다.\n");return EXIT_FAILURE;}
    signal(SIGPIPE,SIG_IGN);const int server=socket(AF_INET,SOCK_STREAM,0);if(server<0)fatal("socket");
    int reuse=1;setsockopt(server,SOL_SOCKET,SO_REUSEADDR,&reuse,sizeof(reuse));
    sockaddr_in address{};address.sin_family=AF_INET;address.sin_addr.s_addr=htonl(INADDR_ANY);
    address.sin_port=htons(static_cast<unsigned short>(port));
    if(bind(server,reinterpret_cast<sockaddr*>(&address),sizeof(address))<0)fatal("bind");
    if(listen(server,16)<0)fatal("listen");
    pthread_t timer;if(pthread_create(&timer,nullptr,scheduler,nullptr)!=0)fatal("pthread_create");pthread_detach(timer);
    std::printf("채팅 서버가 %ld번 포트에서 실행 중입니다.\n",port);
    /* 사용자의 입력 대기가 다른 사용자를 막지 않도록 접속자마다 작업 스레드를 만든다. */
    while(true){
        sockaddr_in peer{};socklen_t size=sizeof(peer);const int socket_id=accept(server,reinterpret_cast<sockaddr*>(&peer),&size);
        if(socket_id<0){if(errno==EINTR)continue;std::perror("accept");continue;}
        timeval timeout{};timeout.tv_sec=3;setsockopt(socket_id,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout));
        Client* client=new Client;client->socket=socket_id;pthread_t thread;
        if(pthread_create(&thread,nullptr,handle_client,client)!=0){send_all(socket_id,"ERR 처리 스레드를 만들지 못했습니다.\n");close(socket_id);delete client;continue;}
        pthread_detach(thread);
    }
}
