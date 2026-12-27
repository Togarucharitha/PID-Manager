#include <iostream>
#include <deque>
#include <queue>
#include <mutex>
#include <thread>
#include <condition_variable>
#include <chrono>
#include <unordered_map>
#include <algorithm>
#include <atomic>
#include <shared_mutex>
#include <iomanip>
#include <functional>
#include <sstream>

using namespace std;
using namespace chrono;

const int MIN_PID = 100;
const int MAX_PID = 5000;
const int PID_RANGE = MAX_PID - MIN_PID + 1;
const int STARVATION_THRESHOLD = 2; // seconds
const int AGING_INTERVAL = 1; // seconds for priority aging

enum Priority { HIGH = 0, MEDIUM = 1, LOW = 2 };

struct Process {
    int processID;
    Priority originalPriority;
    Priority currentPriority;
    steady_clock::time_point arrivalTime;
    int cpuBurst;
    int agingCount;

    Process() : processID(0), originalPriority(LOW), currentPriority(LOW), 
                cpuBurst(0), arrivalTime(steady_clock::now()), agingCount(0) {}

    Process(int pid, Priority p, int burst)
        : processID(pid), originalPriority(p), currentPriority(p),
          cpuBurst(burst), arrivalTime(steady_clock::now()), agingCount(0) {}

    void age() {
        agingCount++;
        if (currentPriority > HIGH && agingCount >= 2) {
            currentPriority = static_cast<Priority>(static_cast<int>(currentPriority) - 1);
            agingCount = 0;
        }
    }
};

// Custom comparator for the ready queue - explicitly handle priority first
struct ProcessCompare {
    bool operator()(const Process& a, const Process& b) {
        // First check priority (lower number = higher priority)
        if (a.currentPriority != b.currentPriority) {
            return a.currentPriority > b.currentPriority;
        }
        // If same priority, check arrival time
        return a.arrivalTime > b.arrivalTime;
    }
};

// Custom comparator for starvation queue
struct StarvationCompare {
    bool operator()(const Process& a, const Process& b) {
        auto now = steady_clock::now();
        auto aStarve = duration_cast<seconds>(now - a.arrivalTime).count();
        auto bStarve = duration_cast<seconds>(now - b.arrivalTime).count();
        return aStarve < bStarve;
    }
};

class PIDManager {
private:
    vector<bool> pidBitmap;
    priority_queue<Process, vector<Process>, ProcessCompare> readyQueue;
    priority_queue<Process, vector<Process>, StarvationCompare> starvationQueue;

    mutable shared_mutex mapMutex;
    mutex queueMutex;
    condition_variable cv;
    unordered_map<int, Process> allocatedPIDs;
    unordered_map<int, Process> starvationMap;
    atomic<bool> terminate{false};
    atomic<bool> isProcessingPID{false};

    // PID ranges - higher priority gets lower PIDs
    atomic<int> highStart{0}, highEnd{PID_RANGE / 3 - 1};
    atomic<int> medStart{PID_RANGE / 3}, medEnd{2 * PID_RANGE / 3 - 1};
    atomic<int> lowStart{2 * PID_RANGE / 3}, lowEnd{PID_RANGE - 1};

    string getFormattedTime() {
        auto now = system_clock::now();
        auto now_time = system_clock::to_time_t(now);
        stringstream ss;
        ss << put_time(localtime(&now_time), "%H:%M:%S");
        return ss.str();
    }

public:
    PIDManager() : pidBitmap(PID_RANGE, false) {}

    void shutdown() {
        terminate = true;
        cv.notify_all();
    }

    void requestPID(int processID, Priority priority, int burst, steady_clock::time_point arrivalTime) {
        Process p(processID, priority, burst);
        p.arrivalTime = arrivalTime;
        
        {
            lock_guard<mutex> lock(queueMutex);
            readyQueue.push(p);
            starvationMap[processID] = p;
            starvationQueue.push(p);
            
            cout << "[" << getFormattedTime() << "] Process " << processID 
                 << " (" << (priority == HIGH ? "HIGH" : priority == MEDIUM ? "MEDIUM" : "LOW") 
                 << ") requested a PID" << endl;
        }
        
        cv.notify_one();
    }

    void processAllocationLoop() {
        while (!terminate) {
            unique_lock<mutex> lock(queueMutex);
            
            // Wait for a process to arrive or the aging interval to elapse
            auto waitResult = cv.wait_for(lock, chrono::seconds(AGING_INTERVAL), [this]() {
                return terminate || !readyQueue.empty();
            });
            
            if (terminate) break;
            
            // Check for and handle starvation
            checkForStarvation();
            
            // Process the queue if processes are available
            if (!readyQueue.empty()) {
                // Always take the highest priority process (which will be at the top of the queue)
                Process nextProcess = readyQueue.top();
                readyQueue.pop();
                
                // Release the mutex while allocating PID and sleeping
                lock.unlock();
                
                isProcessingPID = true;
                allocateAndReleasePID(nextProcess);
                
                // 1-second buffer time after allocation
                this_thread::sleep_for(seconds(1));
                isProcessingPID = false;
                
                // Reacquire the lock for the next iteration
                lock.lock();
                
                // Remove from starvation tracking
                starvationMap.erase(nextProcess.processID);
                rebuildStarvationQueue();
            }
            else if (!waitResult) {
                // No processes processed, apply aging
                applyAging();
            }
        }
    }

private:
    void checkForStarvation() {
        auto now = steady_clock::now();
        vector<int> starvedProcessIDs;
        
        // Find all starved processes
        for (auto& [pid, proc] : starvationMap) {
            auto waitTime = duration_cast<seconds>(now - proc.arrivalTime).count();
            if (waitTime >= STARVATION_THRESHOLD && proc.currentPriority > HIGH) {
                starvedProcessIDs.push_back(pid);
            }
        }
        
        // Promote starved processes
        if (!starvedProcessIDs.empty()) {
            // Create a new queue with promoted processes
            priority_queue<Process, vector<Process>, ProcessCompare> newQueue;
            
            while (!readyQueue.empty()) {
                Process p = readyQueue.top();
                readyQueue.pop();
                
                // Check if this process is starved
                if (find(starvedProcessIDs.begin(), starvedProcessIDs.end(), p.processID) != starvedProcessIDs.end()) {
                    cout << "[" << getFormattedTime() << "] [Starvation] Process " << p.processID 
                         << " promoted to HIGH priority" << endl;
                    p.currentPriority = HIGH;
                    starvationMap[p.processID] = p; // Update starvation map
                }
                
                newQueue.push(p);
            }
            
            readyQueue = move(newQueue);
            rebuildStarvationQueue();
        }
    }
    
    void rebuildStarvationQueue() {
        // Rebuild starvation queue from the map
        priority_queue<Process, vector<Process>, StarvationCompare> newQueue;
        for (const auto& [pid, proc] : starvationMap) {
            newQueue.push(proc);
        }
        starvationQueue = move(newQueue);
    }

    void applyAging() {
        priority_queue<Process, vector<Process>, ProcessCompare> tempQueue;
        bool anyProcessAged = false;
        
        // Age all processes in the queue
        while (!readyQueue.empty()) {
            Process p = readyQueue.top();
            readyQueue.pop();
            
            Priority oldPriority = p.currentPriority;
            p.age();
            
            if (oldPriority != p.currentPriority) {
                cout << "[" << getFormattedTime() << "] [Aging] Process " << p.processID 
                     << " promoted from " << static_cast<int>(oldPriority) 
                     << " to " << static_cast<int>(p.currentPriority) << endl;
                anyProcessAged = true;
                
                // Update in starvation map
                starvationMap[p.processID] = p;
            }
            
            tempQueue.push(p);
        }
        
        readyQueue = move(tempQueue);
        
        if (anyProcessAged) {
            rebuildStarvationQueue();
        }
    }

    void allocateAndReleasePID(const Process& p) {
        int assignedPID = -1;
        bool success = false;

        // First try the appropriate range based on priority
        {
            lock_guard<shared_mutex> lock(mapMutex);
            
            int start, end;
            if (p.currentPriority == HIGH) {
                start = highStart;
                end = highEnd;
            } else if (p.currentPriority == MEDIUM) {
                start = medStart;
                end = medEnd;
            } else {
                start = lowStart;
                end = lowEnd;
            }
            
            // Try to find a free PID in the appropriate range
            for (int i = start; i <= end; ++i) {
                if (!pidBitmap[i]) {
                    pidBitmap[i] = true;
                    assignedPID = i + MIN_PID;
                    allocatedPIDs[assignedPID] = p;
                    success = true;
                    break;
                }
            }
            
            // If no PID found in preferred range, try other ranges
            if (!success) {
                for (int i = 0; i < PID_RANGE; ++i) {
                    if (!pidBitmap[i]) {
                        pidBitmap[i] = true;
                        assignedPID = i + MIN_PID;
                        allocatedPIDs[assignedPID] = p;
                        success = true;
                        break;
                    }
                }
            }
        }

        if (!success) {
            cout << "[" << getFormattedTime() << "] [Failed] No PID available for process " 
                 << p.processID << endl;
            
            // Re-add to queue if allocation failed
            lock_guard<mutex> lock(queueMutex);
            readyQueue.push(p);
            return;
        }

        cout << "[" << getFormattedTime() << "] [Allocated] Process " << p.processID 
             << " with priority " << static_cast<int>(p.currentPriority)
             << " got PID " << assignedPID << endl;

        // Start a thread to simulate process execution and release the PID after burst time
        thread([=, this]() {
            this_thread::sleep_for(seconds(p.cpuBurst));
            releasePID(assignedPID);
        }).detach();
    }

    void releasePID(int pid) {
        {
            lock_guard<shared_mutex> lock(mapMutex);
            if (pid < MIN_PID || pid > MAX_PID) return;
            
            int idx = pid - MIN_PID;
            pidBitmap[idx] = false;
            
            cout << "[" << getFormattedTime() << "] [Released] PID " << pid 
                << " is now free" << endl;
            
            allocatedPIDs.erase(pid);
        }
        cv.notify_one();
    }
};

int main() {
    PIDManager manager;
    thread allocator([&]() { manager.processAllocationLoop(); });

    int n;
    cout << "Enter number of processes: ";
    cin >> n;

    vector<tuple<int, Priority, int, int>> processes;

    for (int i = 0; i < n; ++i) {
        int pid, burst, arrivalOffset;
        string priorityStr;
        Priority priority;

        cout << "\nProcess " << i + 1 << ":\n";
        cout << "Enter Process ID: ";
        cin >> pid;

        cout << "Enter Priority (HIGH / MEDIUM / LOW): ";
        cin >> priorityStr;

        transform(priorityStr.begin(), priorityStr.end(), priorityStr.begin(), ::toupper);

        if (priorityStr == "HIGH") priority = HIGH;
        else if (priorityStr == "MEDIUM") priority = MEDIUM;
        else priority = LOW;

        cout << "Enter CPU Burst Time (in seconds): ";
        cin >> burst;

        cout << "Enter Arrival Offset (in seconds): ";
        cin >> arrivalOffset;

        processes.emplace_back(pid, priority, burst, arrivalOffset);
    }

    auto baseTime = steady_clock::now();

    for (auto& [pid, priority, burst, arrivalOffset] : processes) {
        thread([=, &manager]() {
            this_thread::sleep_for(seconds(arrivalOffset));
            manager.requestPID(pid, priority, burst, baseTime + seconds(arrivalOffset));
        }).detach();
    }

    this_thread::sleep_for(seconds(60));  // Wait longer to handle user input cases
    manager.shutdown();
    allocator.join();

    return 0;
}