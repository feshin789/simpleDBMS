package storage.buffer;

import storage.page.Page;
import java.util.*;

/**
 * LFU（最少使用频率）替换算法实现
 */
public class LFUReplacementStrategy implements ReplacementStrategy {
    private final Map<String, Integer> frequencies = new HashMap<>();
    private final Map<Integer, LinkedHashSet<String>> frequencyGroups = new HashMap<>();
    private int minFrequency = 1;
    
    @Override
    public void onAccess(String pageId) {
        int oldFreq = frequencies.getOrDefault(pageId, 0);
        int newFreq = oldFreq + 1;
        
        frequencies.put(pageId, newFreq);
        
        // 从旧频率组移除
        if (oldFreq > 0) {
            frequencyGroups.get(oldFreq).remove(pageId);
            if (frequencyGroups.get(oldFreq).isEmpty() && oldFreq == minFrequency) {
                minFrequency++;
            }
        }
        
        // 添加到新频率组
        frequencyGroups.computeIfAbsent(newFreq, k -> new LinkedHashSet<>()).add(pageId);
    }
    
    @Override
    public void onInsert(String pageId) {
        frequencies.put(pageId, 1);
        frequencyGroups.computeIfAbsent(1, k -> new LinkedHashSet<>()).add(pageId);
        minFrequency = 1;
    }
    
    @Override
    public String selectVictim(Map<String, Page> pages) {
        if (frequencyGroups.isEmpty()) return null;
        
        LinkedHashSet<String> minFreqGroup = frequencyGroups.get(minFrequency);
        if (minFreqGroup != null && !minFreqGroup.isEmpty()) {
            return minFreqGroup.iterator().next();
        }
        return null;
    }
    
    @Override
    public void onRemove(String pageId) {
        int freq = frequencies.getOrDefault(pageId, 0);
        if (freq > 0) {
            frequencyGroups.get(freq).remove(pageId);
            frequencies.remove(pageId);
        }
    }
    
    @Override
    public String getStrategyName() {
        return "LFU";
    }
}