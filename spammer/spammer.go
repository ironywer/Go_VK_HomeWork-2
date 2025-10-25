package main

import (
	"fmt"
	"sort"
	"sync"
)

func RunPipeline(cmds ...cmd) {
	var wg sync.WaitGroup
	in := make(chan interface{})

	for _, c := range cmds {
		out := make(chan interface{})
		wg.Add(1)

		go func(c cmd, in, out chan interface{}) {
			defer wg.Done()
			defer close(out)
			c(in, out)
		}(c, in, out)

		in = out
	}

	wg.Wait()
}

func SelectUsers(in, out chan interface{}) {

	result := &sync.Map{}
	var wg sync.WaitGroup

	for i := range in {
		if eString, ok := i.(string); ok {
			wg.Add(1)
			go func(eString string) {
				defer wg.Done()
				user := GetUser(eString)
				if _, ok := result.LoadOrStore(user.ID, user); !ok {
					out <- user
				}
			}(eString)
		}
	}
	wg.Wait()
	// 	in - string
	// 	out - User
}

func SelectMessages(in, out chan interface{}) {
	var wg sync.WaitGroup
	// for i := 0; i<GetMessagesMaxUsersBatch
	for true {
		final := false
		users := make([]User, 0, GetMessagesMaxUsersBatch)
		for i := 0; i < GetMessagesMaxUsersBatch; i++ {
			if v, ok := <-in; ok {
				if user, changed := v.(User); changed {
					users = append(users, user)
				}
			} else {
				final = true
				break
			}

		}
		wg.Add(1)
		go func(users []User) {
			defer wg.Done()

			if msgs, err := GetMessages(users...); err != nil {
				fmt.Printf("err %v\n", err)
			} else {
				for _, i := range msgs {
					out <- i
				}
			}
		}(users)
		if final {
			break
		}
	}
	wg.Wait()
	// 	in - User
	// 	out - MsgID
}

func CheckSpam(in, out chan interface{}) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, HasSpamMaxAsyncRequests)
	for id := range in {
		wg.Add(1)
		sem <- struct{}{}
		go func(idmsg MsgID) {
			defer wg.Done()
			defer func() { <-sem }()
			if res, err := HasSpam(idmsg); err != nil {
				fmt.Printf("err %v\n", err)
			} else {
				out <- MsgData{ID: idmsg, HasSpam: res}
			}
		}(id.(MsgID))
	}
	// in - MsgID
	// out - MsgData
	wg.Wait()
}

func CombineResults(in, out chan interface{}) {
	// in - MsgData
	// out - string
	var msgs []MsgData
	for msg := range in {
		msgs = append(msgs, msg.(MsgData))
	}
	sort.Slice(msgs, func(i, j int) bool {
		if msgs[i].HasSpam != msgs[j].HasSpam {
			return msgs[i].HasSpam
		}
		return msgs[i].ID < msgs[j].ID
	})

	for _, msgData := range msgs {
		row := fmt.Sprintf("%t %d", msgData.HasSpam, msgData.ID)
		out <- row
	}
}
